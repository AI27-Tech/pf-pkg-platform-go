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
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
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

// TestMensajeIlegibleYErrorDelHandlerNoTumbanAlWorker: lo que no es un sobre se
// descarta y un handler que falla no detiene el consumo; el siguiente sobre
// válido llega.
func TestMensajeIlegibleYErrorDelHandlerNoTumbanAlWorker(t *testing.T) {
	rdb := cliente(t)
	d := Nueva(rdb)
	llegadas := make(chan string, 4)
	primero := true
	w, _ := d.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error {
		llegadas <- s.EventoID
		if primero {
			primero = false
			return context.DeadlineExceeded
		}
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()
	time.Sleep(200 * time.Millisecond)

	if err := rdb.Publish(ctx, canalBroadcast("sesion.revocada"), "esto no es json").Err(); err != nil {
		t.Fatalf("publicar basura: %v", err)
	}
	for _, id := range []string{"a", "b"} {
		if err := d.Broadcast(ctx, bus.Sobre{EventoID: id, Tipo: "sesion.revocada", Version: 1}); err != nil {
			t.Fatalf("broadcast %s: %v", id, err)
		}
	}
	for _, quiero := range []string{"a", "b"} {
		select {
		case got := <-llegadas:
			if got != quiero {
				t.Fatalf("llegó %q, se esperaba %q (la basura debió descartarse)", got, quiero)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("nunca llegó %q: el worker se detuvo", quiero)
		}
	}
}

// proxy reenvía TCP de un puerto local a destino. Sirve para simular un Redis que
// aparece tarde.
func proxy(t *testing.T, escucha, destino string) {
	t.Helper()
	l, err := net.Listen("tcp", escucha)
	if err != nil {
		t.Fatalf("escuchar %s: %v", escucha, err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				up, err := net.Dial("tcp", destino)
				if err != nil {
					_ = c.Close()
					return
				}
				go func() { _, _ = io.Copy(up, c); _ = up.Close() }()
				_, _ = io.Copy(c, up)
				_ = c.Close()
			}()
		}
	}()
}

// TestArrancaConRedisCaidoYSeRecupera: con Redis inaccesible al arrancar, Run no
// termina (no tumba al RunGroup) y Ready reporta el fallo; cuando Redis aparece,
// el worker se suscribe solo y entrega.
func TestArrancaConRedisCaidoYSeRecupera(t *testing.T) {
	real := cliente(t)
	opts := real.Options()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("puerto libre: %v", err)
	}
	direccion := l.Addr().String()
	_ = l.Close() // nadie escucha todavía

	caido := goredis.NewClient(&goredis.Options{Addr: direccion, MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	t.Cleanup(func() { _ = caido.Close() })
	d := Nueva(caido)
	llegadas := make(chan bus.Sobre, 1)
	w, _ := d.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error { llegadas <- s; return nil })

	if err := w.Ready(context.Background()); err == nil {
		t.Fatal("Ready debió fallar con Redis inaccesible")
	}

	ctx, cancel := context.WithCancel(context.Background())
	hecho := make(chan error, 1)
	go func() { hecho <- w.Run(ctx) }()
	select {
	case err := <-hecho:
		t.Fatalf("Run terminó con Redis caído (devolvió %v) y tumbaría al RunGroup", err)
	case <-time.After(1500 * time.Millisecond):
	}

	proxy(t, direccion, opts.Addr) // Redis "aparece"
	limite := time.Now().Add(6 * time.Second)
	for {
		if err := Nueva(real).Broadcast(ctx, bus.Sobre{EventoID: "tras-recuperar", Tipo: "sesion.revocada", Version: 1}); err != nil {
			t.Fatalf("broadcast: %v", err)
		}
		select {
		case got := <-llegadas:
			if got.EventoID != "tras-recuperar" {
				t.Fatalf("EventoID = %q", got.EventoID)
			}
			cancel()
			if err := <-hecho; err != nil {
				t.Fatalf("Run debió devolver nil al cancelar, devolvió %v", err)
			}
			return
		case <-time.After(300 * time.Millisecond):
		}
		if time.Now().After(limite) {
			t.Fatal("el worker no se recuperó tras aparecer Redis")
		}
	}
}

// corte es un proxy TCP que se puede cortar y reabrir en la misma dirección, para
// simular que Redis se cae y vuelve sin tocar el Redis real.
type corte struct {
	t       *testing.T
	destino string
	addr    string
	mu      sync.Mutex
	l       net.Listener
	conns   []net.Conn
}

func nuevoCorte(t *testing.T, destino string) *corte {
	t.Helper()
	c := &corte{t: t, destino: destino}
	c.abrir("127.0.0.1:0")
	t.Cleanup(c.cortar)
	return c
}

func (c *corte) abrir(addr string) {
	c.t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		c.t.Fatalf("escuchar %s: %v", addr, err)
	}
	c.mu.Lock()
	c.l, c.addr = l, l.Addr().String()
	c.mu.Unlock()
	go func() {
		for {
			cli, err := l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", c.destino)
			if err != nil {
				_ = cli.Close()
				continue
			}
			c.mu.Lock()
			c.conns = append(c.conns, cli, up)
			c.mu.Unlock()
			go func() { _, _ = io.Copy(up, cli); _ = up.Close() }()
			go func() { _, _ = io.Copy(cli, up); _ = cli.Close() }()
		}
	}()
}

// cortar cierra el listener y todas las conexiones vivas.
func (c *corte) cortar() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.l != nil {
		_ = c.l.Close()
	}
	for _, k := range c.conns {
		_ = k.Close()
	}
	c.conns = nil
}

func (c *corte) volver() { c.abrir(c.addr) }

// bufferLog redirige slog.Default a un buffer durante la prueba.
type bufferLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *bufferLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *bufferLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func capturarLog(t *testing.T) *bufferLog {
	t.Helper()
	l := &bufferLog{}
	previo := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(l, nil)))
	t.Cleanup(func() { slog.SetDefault(previo) })
	return l
}

func esperar(t *testing.T, limite time.Duration, msg string, cond func() bool) {
	t.Helper()
	fin := time.Now().Add(limite)
	for !cond() {
		if time.Now().After(fin) {
			t.Fatal(msg)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestReadySigueSanoSiRedisSeCaeDespuesDeConfirmar es el caso de la caída de
// Redis en producción: antes de Run Ready falla; con la suscripción confirmada
// pasa; al caerse Redis SIGUE pasando (la réplica no sale del balanceador), el
// corte queda en el log con su causa, y al volver Redis el worker entrega solo.
func TestReadySigueSanoSiRedisSeCaeDespuesDeConfirmar(t *testing.T) {
	logs := capturarLog(t)
	real := cliente(t)
	px := nuevoCorte(t, real.Options().Addr)
	via := goredis.NewClient(&goredis.Options{Addr: px.addr, MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	t.Cleanup(func() { _ = via.Close() })

	llegadas := make(chan bus.Sobre, 4)
	w, _ := Nueva(via).SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error { llegadas <- s; return nil })
	w.(*suscriptor).salud = 100 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	hecho := make(chan error, 1)
	go func() { hecho <- w.Run(ctx) }()
	defer func() {
		cancel()
		<-hecho
	}()

	sinCorrer, _ := Nueva(real).SubscribeBroadcast(func(context.Context, bus.Sobre) error { return nil })
	if err := sinCorrer.Ready(ctx); err == nil {
		t.Fatal("una suscripción que nunca corrió debe estar no lista aunque Redis esté sano")
	}
	esperar(t, 3*time.Second, "Ready nunca pasó con Redis sano", func() bool { return w.Ready(ctx) == nil })

	px.cortar()
	esperar(t, 3*time.Second, "el corte no quedó en el log", func() bool {
		return strings.Contains(logs.String(), "se perdió la conexión")
	})
	for i := 0; i < 10; i++ { // ~1 s de corte: varios sondeos fallidos
		if err := w.Ready(ctx); err != nil {
			t.Fatalf("Ready falló con Redis caído tras haber estado sano: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Contains(logs.String(), "redis://") {
		t.Fatalf("el log no debe llevar URL: %s", logs.String())
	}

	px.volver()
	esperar(t, 8*time.Second, "no se registró la recuperación", func() bool {
		return strings.Contains(logs.String(), "conexión restablecida")
	})
	limite := time.Now().Add(8 * time.Second)
	for {
		if err := Nueva(real).Broadcast(ctx, bus.Sobre{EventoID: "tras-corte", Tipo: "sesion.revocada", Version: 1}); err != nil {
			t.Fatalf("broadcast: %v", err)
		}
		select {
		case got := <-llegadas:
			if got.EventoID != "tras-corte" {
				t.Fatalf("EventoID = %q", got.EventoID)
			}
			return
		case <-time.After(300 * time.Millisecond):
		}
		if time.Now().After(limite) {
			t.Fatal("el worker no volvió a entregar tras volver Redis")
		}
	}
}

// TestReadyNoSeBloqueaConRedisLento: un Redis que acepta la conexión y nunca
// responde deja a Run esperando la confirmación, pero Ready contesta al instante
// (no consulta a Redis) y reporta no listo.
func TestReadyNoSeBloqueaConRedisLento(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("escuchar: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	var mu sync.Mutex
	var abiertas []net.Conn
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range abiertas {
			_ = c.Close()
		}
	})
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			abiertas = append(abiertas, c) // acepta y calla
			mu.Unlock()
		}
	}()
	lento := goredis.NewClient(&goredis.Options{Addr: l.Addr().String(), MaxRetries: -1, ReadTimeout: 5 * time.Second})
	t.Cleanup(func() { _ = lento.Close() })
	w, _ := Nueva(lento).SubscribeBroadcast(func(context.Context, bus.Sobre) error { return nil })
	ctx, cancel := context.WithCancel(context.Background())
	hecho := make(chan error, 1)
	go func() { hecho <- w.Run(ctx) }()
	defer func() {
		cancel()
		<-hecho
	}()
	time.Sleep(200 * time.Millisecond) // Run ya está colgado esperando a Redis

	inicio := time.Now()
	err = w.Ready(context.Background())
	if err == nil {
		t.Fatal("sin suscripción confirmada Ready debe fallar")
	}
	if d := time.Since(inicio); d > 100*time.Millisecond {
		t.Fatalf("Ready tardó %v con Redis lento; no debe esperar a Redis", d)
	}
}
