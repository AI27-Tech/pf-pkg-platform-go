package aws

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
)

// --- dobles ---------------------------------------------------------------

type fakeSNS struct {
	mu        sync.Mutex
	publicado []*sns.PublishInput
	err       error
}

func (f *fakeSNS) Publish(_ context.Context, in *sns.PublishInput, _ ...func(*sns.Options)) (*sns.PublishOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	f.publicado = append(f.publicado, in)
	return &sns.PublishOutput{}, nil
}

// fakeSQS entrega los lotes guiados uno por uno y después bloquea hasta que se
// cancele el contexto, como un long polling sin mensajes. Registra, en orden, las
// operaciones de acuse.
type fakeSQS struct {
	mu        sync.Mutex
	lotes     [][]sqstypes.Message
	recvErrs  []error // errores a devolver antes de los lotes
	ops       []string
	enviados  []*sqs.SendMessageInput
	borrados  []*sqs.DeleteMessageInput
	sendErr   error
	recibidos int
}

func (f *fakeSQS) ReceiveMessage(ctx context.Context, _ *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	f.mu.Lock()
	f.recibidos++
	if len(f.recvErrs) > 0 {
		err := f.recvErrs[0]
		f.recvErrs = f.recvErrs[1:]
		f.mu.Unlock()
		return nil, err
	}
	if len(f.lotes) > 0 {
		l := f.lotes[0]
		f.lotes = f.lotes[1:]
		f.mu.Unlock()
		return &sqs.ReceiveMessageOutput{Messages: l}, nil
	}
	f.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}

func (f *fakeSQS) DeleteMessage(_ context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, "delete:"+ptrVal(in.ReceiptHandle))
	f.borrados = append(f.borrados, in)
	return &sqs.DeleteMessageOutput{}, nil
}

func (f *fakeSQS) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return nil, f.sendErr
	}
	f.ops = append(f.ops, "dlq:"+ptrVal(in.MessageDeduplicationId))
	f.enviados = append(f.enviados, in)
	return &sqs.SendMessageOutput{}, nil
}

func (f *fakeSQS) operaciones() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ops...)
}

// --- ayudas ---------------------------------------------------------------

const (
	temaAmplia      = "arn:aws:sns:mx-central-1:111111111111:argos-dev-amplia.fifo"
	temaRestringida = "arn:aws:sns:mx-central-1:111111111111:argos-dev-restringida.fifo"
)

func registro() bus.Registry {
	return bus.NuevoRegistry([]bus.TipoRegistrado{
		{Tipo: "viaje.creado", Version: 1},
		{Tipo: "viaje.cerrado", Version: 1},
		{Tipo: "conversacion.creada", Version: 1},
	})
}

func nuevoBus(t *testing.T, s *fakeSNS, q *fakeSQS) (*Bus, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	b := Nuevo(s, q, registro(), Config{
		TemaAmplia: temaAmplia, TemaRestringida: temaRestringida,
		Colas:         map[string]Cola{"mod-a": {URL: "https://sqs/mod-a.fifo", DLQURL: "https://sqs/mod-a-dlq.fifo"}},
		MaxSobreBytes: 2048,
		EsperaLarga:   time.Second,
		Logger:        slog.New(slog.NewTextHandler(logs, nil)),
	})
	return b, logs
}

func sobre(tipo, agregado, id string, sens bus.Sensibilidad) bus.Sobre {
	return bus.Sobre{EventoID: id, Tipo: tipo, Version: 1, AgregadoID: agregado, Sensibilidad: sens,
		OcurridoEn: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC), Payload: []byte(`{"secreto":"no-debe-salir-en-logs"}`),
		TraceContext: map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}}
}

func mensaje(t *testing.T, s bus.Sobre, recibo, grupo string, intento int) sqstypes.Message {
	t.Helper()
	cuerpo, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return crudo(string(cuerpo), recibo, grupo, intento)
}

func crudo(cuerpo, recibo, grupo string, intento int) sqstypes.Message {
	return sqstypes.Message{
		Body: ptr(cuerpo), ReceiptHandle: ptr(recibo), MessageId: ptr("id-" + recibo),
		Attributes: map[string]string{"MessageGroupId": grupo, "ApproximateReceiveCount": strconv.Itoa(intento)},
	}
}

func suscribir(t *testing.T, b *Bus, sup bus.Sensibilidad, filtro []string, h bus.Handler) *consumidor {
	t.Helper()
	w, err := b.Subscribe("mod-a", sup, filtro, h)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	return w.(*consumidor)
}

// --- Publish ---------------------------------------------------------------

func TestPublishArmaElMensajeDeSNS(t *testing.T) {
	s, q := &fakeSNS{}, &fakeSQS{}
	b, _ := nuevoBus(t, s, q)

	original := sobre("viaje.creado", "V1", "e1", "")
	if err := b.Publish(context.Background(), original); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if len(s.publicado) != 1 {
		t.Fatalf("publicados = %d, se esperaba 1", len(s.publicado))
	}
	in := s.publicado[0]
	if ptrVal(in.TopicArn) != temaAmplia {
		t.Errorf("tema = %q, se esperaba el amplio (sensibilidad vacía = amplia)", ptrVal(in.TopicArn))
	}
	if ptrVal(in.MessageGroupId) != "V1" || ptrVal(in.MessageDeduplicationId) != "e1" {
		t.Errorf("grupo = %q, dedup = %q; se esperaba V1 y e1", ptrVal(in.MessageGroupId), ptrVal(in.MessageDeduplicationId))
	}
	if ptrVal(in.MessageAttributes["tipo"].StringValue) != "viaje.creado" || ptrVal(in.MessageAttributes["version"].StringValue) != "1" {
		t.Errorf("atributos = %+v", in.MessageAttributes)
	}
	var vuelta bus.Sobre
	if err := json.Unmarshal([]byte(ptrVal(in.Message)), &vuelta); err != nil {
		t.Fatalf("el cuerpo no es un Sobre: %v", err)
	}
	if vuelta.EventoID != "e1" || vuelta.Tipo != "viaje.creado" || string(vuelta.Payload) != string(original.Payload) ||
		vuelta.TraceContext["traceparent"] != original.TraceContext["traceparent"] || !vuelta.OcurridoEn.Equal(original.OcurridoEn) {
		t.Errorf("el cuerpo no conserva el sobre: %+v", vuelta)
	}
}

func TestPublishRestringidaVaAlTemaRestringido(t *testing.T) {
	s := &fakeSNS{}
	b, _ := nuevoBus(t, s, &fakeSQS{})
	if err := b.Publish(context.Background(), sobre("conversacion.creada", "C1", "r1", bus.SensibilidadRestringida)); err != nil {
		t.Fatal(err)
	}
	if got := ptrVal(s.publicado[0].TopicArn); got != temaRestringida {
		t.Errorf("tema = %q, se esperaba el restringido", got)
	}
}

// El productor no puede publicar lo que nadie aceptará, pero devolver error haría
// que el relay reintente para siempre y bloquee su outbox: se descarta con log de
// error y queda en la cuarentena del productor (D6).
func TestPublishDescartaLoQueNoSePuedePublicar(t *testing.T) {
	grande := sobre("viaje.creado", "V1", "grande", bus.SensibilidadAmplia)
	grande.Payload = bytes.Repeat([]byte("x"), 4096)
	sinID := sobre("viaje.creado", "V1", "", bus.SensibilidadAmplia)

	casos := map[string]struct {
		s      bus.Sobre
		id     string
		motivo string
	}{
		"no registrado":   {sobre("basura.tipo", "V1", "veneno", bus.SensibilidadAmplia), "veneno", "no registrado"},
		"excede el tope":  {grande, "grande", "excede MaxSobreBytes"},
		"sin EventoID":    {sinID, "", "falta clave de orden o EventoID"},
		"sin clave orden": {sobre("viaje.creado", "", "sin-agregado", bus.SensibilidadAmplia), "sin-agregado", "falta clave de orden"},
	}
	for nombre, c := range casos {
		t.Run(nombre, func(t *testing.T) {
			s := &fakeSNS{}
			b, logs := nuevoBus(t, s, &fakeSQS{})
			if err := b.Publish(context.Background(), c.s); err != nil {
				t.Fatalf("debió devolver nil para no bloquear al relay, devolvió %v", err)
			}
			if len(s.publicado) != 0 {
				t.Fatal("no debió publicarse nada")
			}
			if got := b.Cuarentena(); len(got) != 1 || got[0] != c.id {
				t.Errorf("Cuarentena = %v, se esperaba [%q]", got, c.id)
			}
			l := logs.String()
			if !strings.Contains(l, "level=ERROR") || !strings.Contains(l, c.motivo) {
				t.Errorf("el log de error no explica el descarte: %s", l)
			}
			if strings.Contains(l, "no-debe-salir-en-logs") {
				t.Errorf("el log trae el payload: %s", l)
			}
		})
	}
}

func TestPublishDevuelveErrorSiSNSFalla(t *testing.T) {
	s := &fakeSNS{err: errors.New("sin red")}
	b, _ := nuevoBus(t, s, &fakeSQS{})
	if err := b.Publish(context.Background(), sobre("viaje.creado", "V1", "e1", bus.SensibilidadAmplia)); err == nil {
		t.Fatal("un fallo del transporte debe devolverse para que el relay reintente")
	}
	if len(b.Cuarentena()) != 0 {
		t.Error("un fallo transitorio no es cuarentena")
	}
}

func TestPublishSinTemaConfiguradoEsError(t *testing.T) {
	b := Nuevo(&fakeSNS{}, &fakeSQS{}, registro(), Config{TemaAmplia: temaAmplia})
	if err := b.Publish(context.Background(), sobre("conversacion.creada", "C1", "r1", bus.SensibilidadRestringida)); err == nil {
		t.Fatal("sin tema para la superficie restringida debió ser error de configuración")
	}
}

func TestSubscribeValida(t *testing.T) {
	b, _ := nuevoBus(t, &fakeSNS{}, &fakeSQS{})
	h := func(context.Context, bus.Sobre) error { return nil }
	if _, err := b.Subscribe("", bus.SensibilidadAmplia, nil, h); err == nil {
		t.Error("nombre vacío debió fallar")
	}
	if _, err := b.Subscribe("otro", bus.SensibilidadAmplia, nil, h); err == nil {
		t.Error("sin cola configurada debió fallar")
	}
	if _, err := b.Subscribe("mod-a", "secreta", nil, h); err == nil {
		t.Error("superficie desconocida debió fallar")
	}
	w, err := b.Subscribe("mod-a", bus.SensibilidadAmplia, nil, h)
	if err != nil || w.Name() != "bus-durable:mod-a" {
		t.Errorf("Name = %v, err = %v", w, err)
	}
}

// --- consumidor ------------------------------------------------------------

func TestExitoBorraDespuesDelHandler(t *testing.T) {
	q := &fakeSQS{}
	b, _ := nuevoBus(t, &fakeSNS{}, q)
	var visto bus.Sobre
	c := suscribir(t, b, bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		if len(q.operaciones()) != 0 {
			t.Error("se acusó antes de que el handler terminara")
		}
		visto = s
		return nil
	})
	c.entregarLote(context.Background(), []sqstypes.Message{mensaje(t, sobre("viaje.creado", "V1", "e1", bus.SensibilidadAmplia), "r1", "V1", 1)})
	if visto.EventoID != "e1" || string(visto.Payload) != `{"secreto":"no-debe-salir-en-logs"}` {
		t.Fatalf("el handler vio %+v", visto)
	}
	if got := q.operaciones(); len(got) != 1 || got[0] != "delete:r1" {
		t.Errorf("operaciones = %v, se esperaba [delete:r1]", got)
	}
}

func TestFalloDelHandlerNoBorraHastaAgotarIntentos(t *testing.T) {
	q := &fakeSQS{}
	b, _ := nuevoBus(t, &fakeSNS{}, q)
	c := suscribir(t, b, bus.SensibilidadAmplia, nil, func(context.Context, bus.Sobre) error { return errors.New("falla") })

	for intento := 1; intento < 5; intento++ {
		c.entregarLote(context.Background(), []sqstypes.Message{mensaje(t, sobre("viaje.creado", "V1", "e1", bus.SensibilidadAmplia), "r1", "V1", intento)})
	}
	if got := q.operaciones(); len(got) != 0 {
		t.Fatalf("antes del intento 5 no se debe tocar la cola: %v", got)
	}
	if len(b.Cuarentena()) != 0 {
		t.Fatal("aún no es cuarentena")
	}

	c.entregarLote(context.Background(), []sqstypes.Message{mensaje(t, sobre("viaje.creado", "V1", "e1", bus.SensibilidadAmplia), "r1", "V1", 5)})
	// A la DLQ primero y después se borra: la cuarentena se confirma antes de que el grupo avance.
	if got := q.operaciones(); len(got) != 2 || got[0] != "dlq:id-r1" || got[1] != "delete:r1" {
		t.Errorf("operaciones = %v, se esperaba [dlq:id-r1 delete:r1]", got)
	}
	if got := b.Cuarentena(); len(got) != 1 || got[0] != "e1" {
		t.Errorf("Cuarentena = %v", got)
	}
	if ptrVal(q.enviados[0].QueueUrl) != "https://sqs/mod-a-dlq.fifo" || ptrVal(q.enviados[0].MessageGroupId) != "V1" {
		t.Errorf("envío a la DLQ = %+v", q.enviados[0])
	}
}

func TestVenenosoNuncaLlegaAlHandler(t *testing.T) {
	casos := map[string]sqstypes.Message{
		"cuerpo ilegible":        crudo("esto no es json", "r1", "V1", 1),
		"tipo no registrado":     mensajeSinT(sobre("basura.tipo", "V1", "e1", bus.SensibilidadAmplia), "r1", "V1"),
		"superficie equivocada":  mensajeSinT(sobre("conversacion.creada", "C1", "e1", bus.SensibilidadRestringida), "r1", "C1"),
		"cuerpo envuelto de SNS": crudo(`{"Type":"Notification","Message":"{}"}`, "r1", "V1", 1),
	}
	for nombre, m := range casos {
		t.Run(nombre, func(t *testing.T) {
			q := &fakeSQS{}
			b, _ := nuevoBus(t, &fakeSNS{}, q)
			c := suscribir(t, b, bus.SensibilidadAmplia, nil, func(context.Context, bus.Sobre) error {
				t.Error("el venenoso llegó al handler")
				return nil
			})
			c.entregarLote(context.Background(), []sqstypes.Message{m})
			if got := q.operaciones(); len(got) != 2 || got[0] != "dlq:id-r1" || got[1] != "delete:r1" {
				t.Errorf("operaciones = %v", got)
			}
			if len(b.Cuarentena()) != 1 {
				t.Errorf("Cuarentena = %v", b.Cuarentena())
			}
		})
	}
}

func mensajeSinT(s bus.Sobre, recibo, grupo string) sqstypes.Message {
	cuerpo, _ := json.Marshal(s)
	return crudo(string(cuerpo), recibo, grupo, 1)
}

func TestFiltroDeTiposAcusaSinEntregar(t *testing.T) {
	q := &fakeSQS{}
	b, _ := nuevoBus(t, &fakeSNS{}, q)
	var vistos []string
	c := suscribir(t, b, bus.SensibilidadAmplia, []string{"viaje.cerrado"}, func(_ context.Context, s bus.Sobre) error {
		vistos = append(vistos, s.EventoID)
		return nil
	})
	c.entregarLote(context.Background(), []sqstypes.Message{
		mensajeSinT(sobre("viaje.creado", "V1", "fuera", bus.SensibilidadAmplia), "r1", "V1"),
		mensajeSinT(sobre("viaje.cerrado", "V1", "dentro", bus.SensibilidadAmplia), "r2", "V1"),
	})
	if len(vistos) != 1 || vistos[0] != "dentro" {
		t.Errorf("vistos = %v, se esperaba [dentro]", vistos)
	}
	if got := q.operaciones(); len(got) != 2 || got[0] != "delete:r1" || got[1] != "delete:r2" {
		t.Errorf("operaciones = %v", got)
	}
}

// Si un mensaje falla, los siguientes del MISMO grupo en el lote se saltan para no
// romper el orden; los de otros grupos siguen.
func TestUnFalloBloqueaSoloSuGrupoEnElLote(t *testing.T) {
	q := &fakeSQS{}
	b, _ := nuevoBus(t, &fakeSNS{}, q)
	var vistos []string
	c := suscribir(t, b, bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		vistos = append(vistos, s.EventoID)
		if s.EventoID == "a1" {
			return errors.New("falla")
		}
		return nil
	})
	c.entregarLote(context.Background(), []sqstypes.Message{
		mensajeSinT(sobre("viaje.creado", "A", "a1", bus.SensibilidadAmplia), "ra1", "A"),
		mensajeSinT(sobre("viaje.creado", "A", "a2", bus.SensibilidadAmplia), "ra2", "A"),
		mensajeSinT(sobre("viaje.creado", "B", "b1", bus.SensibilidadAmplia), "rb1", "B"),
	})
	if strings.Join(vistos, ",") != "a1,b1" {
		t.Errorf("vistos = %v, se esperaba [a1 b1] (a2 se salta porque a1 falló)", vistos)
	}
	if got := q.operaciones(); len(got) != 1 || got[0] != "delete:rb1" {
		t.Errorf("operaciones = %v, solo b1 se acusa", got)
	}
}

func TestSiLaDLQFallaElMensajeSeQuedaEnLaCola(t *testing.T) {
	q := &fakeSQS{sendErr: errors.New("DLQ no disponible")}
	b, _ := nuevoBus(t, &fakeSNS{}, q)
	c := suscribir(t, b, bus.SensibilidadAmplia, nil, func(context.Context, bus.Sobre) error { return nil })
	c.entregarLote(context.Background(), []sqstypes.Message{crudo("basura", "r1", "V1", 1)})
	if got := q.operaciones(); len(got) != 0 {
		t.Errorf("sin confirmar la cuarentena no se debe borrar: %v", got)
	}
	if len(b.Cuarentena()) != 0 {
		t.Error("no se confirmó la cuarentena")
	}
}

// --- Run -------------------------------------------------------------------

func TestRunSobreviveAFallosDeSQSYReportaReady(t *testing.T) {
	q := &fakeSQS{recvErrs: []error{errors.New("sin red")}}
	b, _ := nuevoBus(t, &fakeSNS{}, q)
	llegada := make(chan string, 1)
	c := suscribir(t, b, bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		llegada <- s.EventoID
		return nil
	})
	q.lotes = [][]sqstypes.Message{{mensaje(t, sobre("viaje.creado", "V1", "e1", bus.SensibilidadAmplia), "r1", "V1", 1)}}

	ctx, cancel := context.WithCancel(context.Background())
	hecho := make(chan error, 1)
	go func() { hecho <- c.Run(ctx) }()

	// Tras el primer fallo, Ready lo refleja; Run no termina.
	limite := time.Now().Add(2 * time.Second)
	for c.Ready(ctx) == nil {
		if time.Now().After(limite) {
			t.Fatal("Ready no reflejó el fallo de SQS")
		}
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case got := <-llegada:
		if got != "e1" {
			t.Fatalf("llegó %q", got)
		}
	case err := <-hecho:
		t.Fatalf("Run terminó (%v) y tumbaría al RunGroup", err)
	case <-time.After(4 * time.Second):
		t.Fatal("el consumidor no se recuperó")
	}
	if err := c.Ready(ctx); err != nil {
		t.Errorf("Ready tras recuperarse = %v", err)
	}
	cancel()
	select {
	case err := <-hecho:
		if err != nil {
			t.Errorf("Run debió devolver nil al cancelar, devolvió %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run no terminó al cancelar")
	}
}
