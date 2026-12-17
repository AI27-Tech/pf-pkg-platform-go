//go:build aws

// Pruebas del adaptador contra un emulador de SNS y SQS que habla el protocolo
// (no un doble nuestro). Llevan la etiqueta "aws" para no romper CI sin emulador.
// Para correrlas:
//
//	docker run --rm -p 5000:5000 motoserver/moto:latest
//	AWS_ENDPOINT_URL=http://127.0.0.1:5000 go test -tags aws ./bus/aws/
//
// Se usa moto (Apache 2.0) y no LocalStack: desde el 2026-03-23 LocalStack exige
// suscripción para uso comercial, y su versión 3.8 reparte los mensajes de SNS FIFO
// en hilos y los invierte dentro de un mismo grupo (3 de 12 corridas de
// OrdenPorClaveDeAgregado), aunque mandados directo a SQS llegan en orden. Un
// emulador NO acredita el servicio real: no aplica políticas de acceso ni cifrado,
// y la definición de terminado de E0-T13 pide repetir esta batería contra SNS y SQS
// de argos-dev (E0-T11 y E0-T12), incluida TestDosReplicasNoCorrenElMismoGrupoALaVez
// con BUS_AWS_REAL=1.
package aws

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus/bustest"
)

var contador atomic.Int64

func endpoint() string {
	if u := os.Getenv("AWS_ENDPOINT_URL"); u != "" {
		return u
	}
	return "http://127.0.0.1:4566"
}

// contraAWSReal indica que la batería corre contra SNS y SQS de AWS y no contra un emulador.
func contraAWSReal() bool { return os.Getenv("BUS_AWS_REAL") == "1" }

// clientes abre los clientes. Contra un emulador usa credenciales de mentira y el
// endpoint de AWS_ENDPOINT_URL; con BUS_AWS_REAL=1 usa la cadena de credenciales y
// la región del entorno, sin endpoint fijo.
func clientes(t *testing.T) (*sns.Client, *sqs.Client) {
	t.Helper()
	var opts []func(*config.LoadOptions) error
	if contraAWSReal() {
		region := os.Getenv("AWS_REGION")
		if region == "" {
			region = "mx-central-1"
		}
		opts = append(opts, config.WithRegion(region))
	} else {
		opts = append(opts,
			config.WithRegion("mx-central-1"),
			config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
			config.WithBaseEndpoint(endpoint()),
		)
	}
	cfg, err := config.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		t.Fatalf("config de AWS: %v", err)
	}
	return sns.NewFromConfig(cfg), sqs.NewFromConfig(cfg)
}

type consumidorInfra struct {
	nombre     string
	superficie bus.Sensibilidad
}

// montar crea lo que la infraestructura como código entregaría: dos temas FIFO,
// y por consumidor una cola FIFO con su DLQ, suscrita en entrega cruda. Cada
// llamada usa nombres únicos, para que las subpruebas no se mezclen.
func montar(t *testing.T, sc *sns.Client, qc *sqs.Client, consumidores []consumidorInfra) Config {
	t.Helper()
	ctx := context.Background()
	n := contador.Add(1)
	sufijo := fmt.Sprintf("%d-%d", time.Now().UnixNano()%1_000_000_000, n)

	temas := map[bus.Sensibilidad]string{}
	for _, sens := range []bus.Sensibilidad{bus.SensibilidadAmplia, bus.SensibilidadRestringida} {
		out, err := sc.CreateTopic(ctx, &sns.CreateTopicInput{
			Name:       awssdk.String(fmt.Sprintf("t-%s-%s.fifo", sens, sufijo)),
			Attributes: map[string]string{"FifoTopic": "true", "ContentBasedDeduplication": "false"},
		})
		if err != nil {
			t.Fatalf("crear tema %s: %v", sens, err)
		}
		temas[sens] = awssdk.ToString(out.TopicArn)
		arn := temas[sens]
		// Borrar un tema borra también sus suscripciones.
		t.Cleanup(func() {
			_, _ = sc.DeleteTopic(context.Background(), &sns.DeleteTopicInput{TopicArn: awssdk.String(arn)})
		})
	}

	cfg := Config{
		TemaAmplia:      temas[bus.SensibilidadAmplia],
		TemaRestringida: temas[bus.SensibilidadRestringida],
		Colas:           map[string]Cola{},
		Visibilidad:     time.Second, // acelera el reintento de AcuseTrasCommit
		EsperaLarga:     time.Second,
	}
	for _, c := range consumidores {
		dlq, err := qc.CreateQueue(ctx, &sqs.CreateQueueInput{
			QueueName:  awssdk.String(fmt.Sprintf("q-%s-%s-dlq.fifo", c.nombre, sufijo)),
			Attributes: map[string]string{"FifoQueue": "true"},
		})
		if err != nil {
			t.Fatalf("crear DLQ de %s: %v", c.nombre, err)
		}
		dlqURL := awssdk.ToString(dlq.QueueUrl)
		t.Cleanup(func() {
			_, _ = qc.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: awssdk.String(dlqURL)})
		})
		dlqARN := arnDeCola(t, qc, dlqURL)
		redrive, _ := json.Marshal(map[string]any{"deadLetterTargetArn": dlqARN, "maxReceiveCount": 5})
		q, err := qc.CreateQueue(ctx, &sqs.CreateQueueInput{
			QueueName: awssdk.String(fmt.Sprintf("q-%s-%s.fifo", c.nombre, sufijo)),
			Attributes: map[string]string{
				"FifoQueue":         "true",
				"VisibilityTimeout": "1",
				"RedrivePolicy":     string(redrive),
			},
		})
		if err != nil {
			t.Fatalf("crear cola de %s: %v", c.nombre, err)
		}
		qURL := awssdk.ToString(q.QueueUrl)
		t.Cleanup(func() {
			_, _ = qc.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: awssdk.String(qURL)})
		})
		if _, err := sc.Subscribe(ctx, &sns.SubscribeInput{
			TopicArn:   awssdk.String(temas[c.superficie]),
			Protocol:   awssdk.String("sqs"),
			Endpoint:   awssdk.String(arnDeCola(t, qc, qURL)),
			Attributes: map[string]string{"RawMessageDelivery": "true"},
		}); err != nil {
			t.Fatalf("suscribir %s: %v", c.nombre, err)
		}
		cfg.Colas[c.nombre] = Cola{URL: qURL, DLQURL: awssdk.ToString(dlq.QueueUrl)}
	}
	return cfg
}

func arnDeCola(t *testing.T, qc *sqs.Client, url string) string {
	t.Helper()
	out, err := qc.GetQueueAttributes(context.Background(), &sqs.GetQueueAttributesInput{
		QueueUrl: awssdk.String(url), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	if err != nil {
		t.Fatalf("ARN de %s: %v", url, err)
	}
	return out.Attributes["QueueArn"]
}

// TestContratoDelBus corre la batería de contrato de bus/bustest contra el
// emulador: orden por agregado, venenoso a cuarentena antes del acuse, duplicado,
// acuse tras commit y separación amplia/restringida.
func TestContratoDelBus(t *testing.T) {
	bustest.Ejecutar(t, func(t *testing.T, reg bus.Registry) bustest.Adaptador {
		sc, qc := clientes(t)
		cfg := montar(t, sc, qc, []consumidorInfra{
			{"mod-a", bus.SensibilidadAmplia},
			{"mod-amplia", bus.SensibilidadAmplia},
			{"mod-restr", bus.SensibilidadRestringida},
		})
		b := Nuevo(sc, qc, reg, cfg)
		return bustest.Adaptador{Publisher: b, Subscriber: b, Cuarentena: b.Cuarentena}
	})
}

// TestCuarentenaDeUnConsumidor: un handler que siempre falla agota los 5 intentos y
// el sobre queda en la DLQ real, con su EventoID en Cuarentena() y sin pasar a
// otros consumidores. Es la promesa «5 intentos y cuarentena».
func TestCuarentenaTrasCincoIntentos(t *testing.T) {
	sc, qc := clientes(t)
	cfg := montar(t, sc, qc, []consumidorInfra{{"mod-a", bus.SensibilidadAmplia}})
	reg := bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}})
	b := Nuevo(sc, qc, reg, cfg)

	var intentos atomic.Int64
	w, err := b.Subscribe("mod-a", bus.SensibilidadAmplia, nil, func(context.Context, bus.Sobre) error {
		intentos.Add(1)
		return fmt.Errorf("siempre falla")
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()

	if err := b.Publish(ctx, bus.Sobre{EventoID: "veneno-5", Tipo: "viaje.creado", Version: 1, AgregadoID: "V1", OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	limite := time.Now().Add(30 * time.Second)
	for len(b.Cuarentena()) == 0 {
		if time.Now().After(limite) {
			t.Fatalf("tras %d intentos el sobre no llegó a cuarentena", intentos.Load())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if got := intentos.Load(); got != 5 {
		t.Errorf("intentos = %d, se esperaban exactamente 5", got)
	}
	// La DLQ real recibió el mensaje y la cola principal quedó vacía.
	out, err := qc.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: awssdk.String(cfg.Colas["mod-a"].DLQURL), WaitTimeSeconds: 2})
	if err != nil || len(out.Messages) != 1 {
		t.Fatalf("DLQ: %d mensajes, err = %v; se esperaba 1", len(out.Messages), err)
	}
	var s bus.Sobre
	if err := json.Unmarshal([]byte(awssdk.ToString(out.Messages[0].Body)), &s); err != nil || s.EventoID != "veneno-5" {
		t.Errorf("la DLQ no trae el sobre original: %+v, err = %v", s, err)
	}
}

// TestFiltroPorTipoEnSNS: con una política de filtro por el atributo «tipo», la
// cola solo recibe los tipos pedidos.
func TestFiltroPorTipoEnSNS(t *testing.T) {
	sc, qc := clientes(t)
	cfg := montar(t, sc, qc, []consumidorInfra{{"mod-a", bus.SensibilidadAmplia}})
	reg := bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}, {Tipo: "viaje.cerrado", Version: 1}})
	b := Nuevo(sc, qc, reg, cfg)

	subs, err := sc.ListSubscriptionsByTopic(context.Background(), &sns.ListSubscriptionsByTopicInput{TopicArn: awssdk.String(cfg.TemaAmplia)})
	if err != nil || len(subs.Subscriptions) != 1 {
		t.Fatalf("suscripciones: %v, err = %v", subs, err)
	}
	if _, err := sc.SetSubscriptionAttributes(context.Background(), &sns.SetSubscriptionAttributesInput{
		SubscriptionArn: subs.Subscriptions[0].SubscriptionArn,
		AttributeName:   awssdk.String("FilterPolicy"),
		AttributeValue:  awssdk.String(`{"tipo":["viaje.cerrado"]}`),
	}); err != nil {
		t.Fatalf("política de filtro: %v", err)
	}

	vistos := make(chan string, 4)
	w, _ := b.Subscribe("mod-a", bus.SensibilidadAmplia, []string{"viaje.cerrado"}, func(_ context.Context, s bus.Sobre) error {
		vistos <- s.EventoID
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()

	for i, tipo := range []string{"viaje.creado", "viaje.cerrado"} {
		if err := b.Publish(ctx, bus.Sobre{EventoID: "e" + strconv.Itoa(i), Tipo: tipo, Version: 1, AgregadoID: "V1", OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case got := <-vistos:
		if got != "e1" {
			t.Fatalf("llegó %q, se esperaba solo e1 (viaje.cerrado)", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no llegó el evento filtrado")
	}
	select {
	case got := <-vistos:
		t.Fatalf("llegó un tipo fuera del filtro: %q", got)
	case <-time.After(500 * time.Millisecond):
	}
}

// TestVenenosoDelLadoDelConsumidor: lo que llega a la cola sin pasar por Publish
// (cuerpo ilegible, sin el JSON de un Sobre) va a la DLQ real sin tocar al handler.
func TestVenenosoDelLadoDelConsumidor(t *testing.T) {
	sc, qc := clientes(t)
	cfg := montar(t, sc, qc, []consumidorInfra{{"mod-a", bus.SensibilidadAmplia}})
	b := Nuevo(sc, qc, bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}}), cfg)

	w, _ := b.Subscribe("mod-a", bus.SensibilidadAmplia, nil, func(context.Context, bus.Sobre) error {
		t.Error("el cuerpo ilegible llegó al handler")
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()

	if _, err := qc.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: awssdk.String(cfg.Colas["mod-a"].URL), MessageBody: awssdk.String("esto no es un sobre"),
		MessageGroupId: awssdk.String("G1"), MessageDeduplicationId: awssdk.String("basura-1"),
	}); err != nil {
		t.Fatalf("enviar basura a la cola: %v", err)
	}

	limite := time.Now().Add(10 * time.Second)
	for len(b.Cuarentena()) == 0 {
		if time.Now().After(limite) {
			t.Fatal("el cuerpo ilegible no llegó a cuarentena")
		}
		time.Sleep(50 * time.Millisecond)
	}
	out, err := qc.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: awssdk.String(cfg.Colas["mod-a"].DLQURL), WaitTimeSeconds: 2})
	if err != nil || len(out.Messages) != 1 || awssdk.ToString(out.Messages[0].Body) != "esto no es un sobre" {
		t.Fatalf("DLQ: %+v, err = %v", out, err)
	}
}

func sobreDe(id, agregado string) bus.Sobre {
	return bus.Sobre{EventoID: id, Tipo: "viaje.creado", Version: 1, AgregadoID: agregado, OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}
}

// TestUnMensajeSanoNoPagaLosFallosDeSuVecino: dos mensajes del mismo grupo; el
// primero falla siempre y el segundo falla una sola vez. El segundo no debe llegar
// a la DLQ por los intentos que gastó esperando: debe correr, fallar una vez y
// pasar en su segundo intento, y solo el primero queda en cuarentena.
func TestUnMensajeSanoNoPagaLosFallosDeSuVecino(t *testing.T) {
	sc, qc := clientes(t)
	cfg := montar(t, sc, qc, []consumidorInfra{{"mod-a", bus.SensibilidadAmplia}})
	b := Nuevo(sc, qc, bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}}), cfg)

	var llamadas = map[string]*atomic.Int64{"m1": {}, "m2": {}}
	var m2Exitoso atomic.Bool
	w, _ := b.Subscribe("mod-a", bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		n := llamadas[s.EventoID].Add(1)
		if s.EventoID == "m1" || n == 1 {
			return fmt.Errorf("falla")
		}
		m2Exitoso.Store(true)
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()
	for _, id := range []string{"m1", "m2"} {
		if err := b.Publish(ctx, sobreDe(id, "G")); err != nil {
			t.Fatal(err)
		}
	}

	limite := time.Now().Add(40 * time.Second)
	for !m2Exitoso.Load() {
		if time.Now().After(limite) {
			t.Fatalf("m2 no pasó: llamadas m1=%d m2=%d, cuarentena=%v", llamadas["m1"].Load(), llamadas["m2"].Load(), b.Cuarentena())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if got := llamadas["m1"].Load(); got != 5 {
		t.Errorf("m1 corrió %d veces, se esperaban 5", got)
	}
	if got := llamadas["m2"].Load(); got != 2 {
		t.Errorf("m2 corrió %d veces, se esperaban 2 (falla y pasa)", got)
	}
	if got := b.Cuarentena(); len(got) != 1 || got[0] != "m1" {
		t.Errorf("Cuarentena = %v, se esperaba solo [m1]", got)
	}
}

// TestDosReplicasNoCorrenElMismoGrupoALaVez: dos consumidores sobre la misma cola
// (dos réplicas) con handler lento y visibilidad corta nunca ejecutan a la vez dos
// mensajes del mismo grupo, y el grupo avanza en orden.
//
// Solo corre contra AWS real (BUS_AWS_REAL=1): moto no aplica la exclusión por
// grupo de SQS FIFO cuando los consumidores ya esperan en long polling. Lo
// comprobé con el SDK crudo, sin el adaptador: dos pollers a la espera y seis
// mensajes del mismo grupo ejecutaron 2 a la vez en 5 de 5 corridas. Lo que el
// adaptador aporta a esta garantía (un mensaje por recepción y un plazo del handler
// menor que la visibilidad) está cubierto en aws_test.go.
func TestDosReplicasNoCorrenElMismoGrupoALaVez(t *testing.T) {
	if !contraAWSReal() {
		t.Skip("el emulador no aplica la exclusión por grupo de SQS FIFO; correr contra AWS real con BUS_AWS_REAL=1")
	}
	sc, qc := clientes(t)
	cfg := montar(t, sc, qc, []consumidorInfra{{"mod-a", bus.SensibilidadAmplia}})
	b := Nuevo(sc, qc, bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}}), cfg)

	var enCurso, maxEnCurso atomic.Int64
	var mu sync.Mutex
	var orden []string
	h := func(_ context.Context, s bus.Sobre) error {
		n := enCurso.Add(1)
		for {
			m := maxEnCurso.Load()
			if n <= m || maxEnCurso.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(300 * time.Millisecond)
		enCurso.Add(-1)
		mu.Lock()
		orden = append(orden, s.EventoID)
		mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < 2; i++ {
		w, _ := b.Subscribe("mod-a", bus.SensibilidadAmplia, nil, h)
		go func() { _ = w.Run(ctx) }()
	}
	ids := []string{"g1", "g2", "g3", "g4", "g5", "g6"}
	for _, id := range ids {
		if err := b.Publish(ctx, sobreDe(id, "G")); err != nil {
			t.Fatal(err)
		}
	}
	limite := time.Now().Add(30 * time.Second)
	for {
		mu.Lock()
		n := len(orden)
		mu.Unlock()
		if n >= len(ids) {
			break
		}
		if time.Now().After(limite) {
			t.Fatalf("solo se entregaron %d de %d", n, len(ids))
		}
		time.Sleep(100 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if maxEnCurso.Load() != 1 {
		t.Errorf("hubo %d handlers del mismo grupo a la vez, se esperaba 1", maxEnCurso.Load())
	}
	for i, id := range ids {
		if orden[i] != id {
			t.Fatalf("orden = %v, se esperaba %v", orden, ids)
		}
	}
}
