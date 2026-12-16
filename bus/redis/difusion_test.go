//go:build redis

// Pruebas del Broadcaster contra un Redis REAL, no un doble
// (principle-prove-it-works). Llevan el build tag "redis" para no romper CI sin
// broker. Para correrlas:
//
//	docker run --rm -p 6379:6379 redis:7-alpine
//	go test -tags redis ./bus/redis/
//
// La URL se toma de REDIS_URL (default redis://127.0.0.1:6379/0).
package redis

import (
	"context"
	"os"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus/bustest"
)

func cliente(t *testing.T) *goredis.Client {
	t.Helper()
	url := os.Getenv("REDIS_URL")
	if url == "" {
		url = "redis://127.0.0.1:6379/0"
	}
	opts, err := goredis.ParseURL(url)
	if err != nil {
		t.Fatalf("REDIS_URL inválida: %v", err)
	}
	rdb := goredis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// TestBroadcasterContrato ejerce la batería de contrato del Broadcaster: dos
// réplicas suscritas deben recibir cada difusión (ADR 29 §3).
func TestBroadcasterContrato(t *testing.T) {
	bustest.EjecutarBroadcaster(t, func(t *testing.T) bus.Broadcaster {
		return Nueva(cliente(t))
	})
}

// TestDifusionConservaTodoElSobre: el sobre llega con todos sus campos, incluido
// TraceContext, que sostiene la continuación de traza.
func TestDifusionConservaTodoElSobre(t *testing.T) {
	d := Nueva(cliente(t))
	llegadas := make(chan bus.Sobre, 2)
	w, err := d.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error {
		llegadas <- s
		return nil
	})
	if err != nil {
		t.Fatalf("suscribir: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()
	time.Sleep(200 * time.Millisecond)

	ahora := time.Now().UTC()
	traza := map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	original := bus.Sobre{
		EventoID: "rev-1", Tipo: "sesion.revocada", Version: 1, AgregadoID: "sesion-abc",
		Sensibilidad: bus.SensibilidadRestringida, OcurridoEn: ahora,
		Payload: []byte(`{"sesion_id":"sesion-abc"}`), TraceContext: traza,
	}
	if err := d.Broadcast(ctx, original); err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	select {
	case got := <-llegadas:
		if got.EventoID != "rev-1" || got.Tipo != "sesion.revocada" || got.Version != 1 ||
			got.AgregadoID != "sesion-abc" || got.Sensibilidad != bus.SensibilidadRestringida ||
			!got.OcurridoEn.Equal(ahora) || string(got.Payload) != `{"sesion_id":"sesion-abc"}` ||
			got.TraceContext["traceparent"] != traza["traceparent"] {
			t.Fatalf("sobre difundido = %+v, no coincide con el publicado", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("la difusión nunca llegó")
	}
}

// TestSuscriptorSeVaAlCancelar: Run devuelve nil al cancelar el contexto y no
// deja la suscripción de patrón colgada en el servidor (PUBSUB NUMPAT = 0).
func TestSuscriptorSeVaAlCancelar(t *testing.T) {
	rdb := cliente(t)
	d := Nueva(rdb)
	w, _ := d.SubscribeBroadcast(func(context.Context, bus.Sobre) error { return nil })
	ctx, cancel := context.WithCancel(context.Background())
	hecho := make(chan error, 1)
	go func() { hecho <- w.Run(ctx) }()

	esperarNumPat := func(quiero int64, msg string) {
		t.Helper()
		limite := time.Now().Add(3 * time.Second)
		for {
			n, err := rdb.PubSubNumPat(context.Background()).Result()
			if err != nil {
				t.Fatalf("NUMPAT: %v", err)
			}
			if n == quiero {
				return
			}
			if time.Now().After(limite) {
				t.Fatalf("%s: NUMPAT = %d, se esperaba %d", msg, n, quiero)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	esperarNumPat(1, "suscrito")
	cancel()
	select {
	case err := <-hecho:
		if err != nil {
			t.Fatalf("Run debió devolver nil al cancelar, devolvió %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run no terminó al cancelar el contexto")
	}
	esperarNumPat(0, "tras cancelar")
}

// TestLatidoLlegaPorRedis: el emisor genérico de bus difunde por Redis y un
// suscriptor ve el latido con el Tipo reservado.
func TestLatidoLlegaPorRedis(t *testing.T) {
	d := Nueva(cliente(t))
	llegadas := make(chan bus.Sobre, 8)
	w, _ := d.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error {
		llegadas <- s
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()
	time.Sleep(200 * time.Millisecond)
	go func() { _ = bus.NuevoEmisorHeartbeat(d, 50*time.Millisecond).Run(ctx) }()

	for i := 0; i < 2; i++ {
		select {
		case got := <-llegadas:
			if got.Tipo != bus.TipoHeartbeat {
				t.Fatalf("Tipo = %q, se esperaba %q", got.Tipo, bus.TipoHeartbeat)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("llegaron %d latidos, se esperaban 2", i)
		}
	}
}
