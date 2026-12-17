//go:build aws && redis

// Prueba del driver "aws" de punta a punta: Abrir lee el entorno, construye los
// clientes y los tres puertos funcionan contra un emulador de SNS y SQS (moto) y un
// Redis real. Para correrla:
//
//	docker run --rm -p 5000:5000 motoserver/moto:latest
//	docker run --rm -p 6379:6379 redis:7-alpine
//	AWS_ENDPOINT_URL=http://127.0.0.1:5000 AWS_REGION=mx-central-1 \
//	  AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
//	  REDIS_URL=redis://127.0.0.1:6379/0 go test -tags 'aws redis' ./bus/driver/
package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
)

// infraAWS crea en el emulador los dos temas y la cola "mod-a" con su DLQ, suscrita en
// entrega cruda, y devuelve las variables de entorno (sin REDIS_URL).
func infraAWS(t *testing.T) map[string]string {
	t.Helper()
	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sc, qc := sns.NewFromConfig(cfg), sqs.NewFromConfig(cfg)
	sufijo := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)

	tema, err := sc.CreateTopic(ctx, &sns.CreateTopicInput{Name: awssdk.String("d-amplia-" + sufijo + ".fifo"),
		Attributes: map[string]string{"FifoTopic": "true", "ContentBasedDeduplication": "false"}})
	if err != nil {
		t.Fatal(err)
	}
	restringida, err := sc.CreateTopic(ctx, &sns.CreateTopicInput{Name: awssdk.String("d-restringida-" + sufijo + ".fifo"),
		Attributes: map[string]string{"FifoTopic": "true", "ContentBasedDeduplication": "false"}})
	if err != nil {
		t.Fatal(err)
	}
	dlq, _ := qc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: awssdk.String("d-q-dlq-" + sufijo + ".fifo"), Attributes: map[string]string{"FifoQueue": "true"}})
	q, err := qc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: awssdk.String("d-q-" + sufijo + ".fifo"),
		Attributes: map[string]string{"FifoQueue": "true", "VisibilityTimeout": "5"}})
	if err != nil {
		t.Fatal(err)
	}
	attrs, err := qc.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: q.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sc.Subscribe(ctx, &sns.SubscribeInput{TopicArn: tema.TopicArn, Protocol: awssdk.String("sqs"),
		Endpoint: awssdk.String(attrs.Attributes["QueueArn"]), Attributes: map[string]string{"RawMessageDelivery": "true"}}); err != nil {
		t.Fatal(err)
	}
	colas, _ := json.Marshal(map[string]colaJSON{"mod-a": {URL: awssdk.ToString(q.QueueUrl), DLQURL: awssdk.ToString(dlq.QueueUrl)}})
	return map[string]string{
		EnvDriver: "aws", EnvAWSTemaAmplia: awssdk.ToString(tema.TopicArn), EnvAWSTemaRestringida: awssdk.ToString(restringida.TopicArn),
		EnvAWSColas: string(colas),
	}
}

func TestAWSDeExtremoAExtremo(t *testing.T) {
	ctx := context.Background()
	env := infraAWS(t)
	env[EnvRedisURL] = os.Getenv("REDIS_URL")
	reg := bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}, {Tipo: "sesion.revocada", Version: 1}})
	p, cerrar, err := Abrir(ctx, reg, func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("Abrir: %v", err)
	}
	defer cerrar() // idempotente: el cierre explícito de abajo comprueba que cerró

	durable := make(chan string, 1)
	wd, err := p.Subscriber.Subscribe("mod-a", bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		durable <- s.EventoID
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	difusion := make(chan string, 1)
	wb, _ := p.Broadcaster.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error { difusion <- s.EventoID; return nil })
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = wd.Run(rctx) }()
	go func() { _ = wb.Run(rctx) }()
	time.Sleep(300 * time.Millisecond)

	s := bus.Sobre{EventoID: "e1", Tipo: "viaje.creado", Version: 1, AgregadoID: "V1", OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}
	if err := p.Publisher.Publish(rctx, s); err != nil {
		t.Fatalf("publish por SNS: %v", err)
	}
	if err := p.Broadcaster.Broadcast(rctx, bus.Sobre{EventoID: "rev1", Tipo: "sesion.revocada", Version: 1}); err != nil {
		t.Fatalf("difusión por Redis: %v", err)
	}
	select {
	case got := <-durable:
		if got != "e1" {
			t.Errorf("durable: llegó %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Error("el evento no llegó por SNS y SQS")
	}
	select {
	case got := <-difusion:
		if got != "rev1" {
			t.Errorf("difusión: llegó %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Error("la difusión no llegó por Redis")
	}

	cancel()
	cerrar()
	if err := p.Broadcaster.Broadcast(ctx, bus.Sobre{EventoID: "rev2", Tipo: "sesion.revocada", Version: 1}); err == nil {
		t.Error("tras cerrar, la difusión debió fallar: el cierre no cerró el cliente de Redis")
	}
}

// Redis caído al arrancar: Abrir falla de inmediato, igual que NATS (el bus es parte
// del camino de datos).
func TestAWSFallaAlArrancarSiRedisNoResponde(t *testing.T) {
	env := map[string]string{
		EnvDriver: "aws", EnvAWSTemaAmplia: "a", EnvAWSTemaRestringida: "r",
		EnvAWSColas: `{"x":{"url":"u","dlq_url":"d"}}`, EnvRedisURL: "redis://127.0.0.1:1/0",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := Abrir(ctx, bus.NuevoRegistry(nil), func(k string) string { return env[k] }); err == nil {
		t.Fatal("debió fallar con Redis inaccesible")
	}
}

// Un servicio que no difunde (tracking) abre el bus durable sin Redis: sin REDIS_URL,
// el Broadcaster es nil y publicar por SNS y recibir por SQS funciona.
func TestAWSSinDifusionNoNecesitaRedis(t *testing.T) {
	ctx := context.Background()
	env := infraAWS(t)
	reg := bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}})
	p, cerrar, err := Abrir(ctx, reg, func(k string) string { return env[k] }, SinDifusion())
	if err != nil {
		t.Fatalf("Abrir sin Redis: %v", err)
	}
	defer cerrar()
	if p.Broadcaster != nil {
		t.Error("el Broadcaster debe ser nil")
	}

	llegada := make(chan string, 1)
	w, err := p.Subscriber.Subscribe("mod-a", bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		llegada <- s.EventoID
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = w.Run(rctx) }()
	time.Sleep(300 * time.Millisecond)
	s := bus.Sobre{EventoID: "e-sd", Tipo: "viaje.creado", Version: 1, AgregadoID: "V1", OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}
	if err := p.Publisher.Publish(rctx, s); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-llegada:
		if got != "e-sd" {
			t.Errorf("llegó %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Error("el evento no llegó por SNS y SQS")
	}
}
