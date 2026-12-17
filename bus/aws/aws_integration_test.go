//go:build aws

// Pruebas del adaptador contra un emulador de SNS y SQS REAL en el sentido de que
// habla el protocolo (no un doble nuestro). Llevan la etiqueta "aws" para no
// romper CI sin emulador. Para correrlas:
//
//	docker run --rm -p 4566:4566 -e SERVICES=sns,sqs localstack/localstack:3.8
//	AWS_ENDPOINT_URL=http://127.0.0.1:4566 go test -tags aws ./bus/aws/
//
// Se fija la 3.8: desde el 2026-03-23 LocalStack exige suscripción para uso
// comercial, y esa versión es anterior. Un emulador NO acredita el servicio real:
// la definición de terminado de E0-T13 pide repetir esta batería contra SNS y SQS
// de argos-dev (E0-T11 y E0-T12).
package aws

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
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

func clientes(t *testing.T) (*sns.Client, *sqs.Client) {
	t.Helper()
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("mx-central-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
		config.WithBaseEndpoint(endpoint()),
	)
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
		dlqARN := arnDeCola(t, qc, awssdk.ToString(dlq.QueueUrl))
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
