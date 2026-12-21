package redis

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// TestReadyNoConsultaARedis: Ready solo lee si la suscripción ya se confirmó. Con
// rdb nil, cualquier Ping entraría en pánico: así la prueba corre sin Redis y
// atrapa el regreso a un Ready que depende de Redis en cada sondeo.
func TestReadyNoConsultaARedis(t *testing.T) {
	s := &suscriptor{}
	if err := s.Ready(context.Background()); err == nil {
		t.Fatal("antes de la primera suscripción Ready debe fallar")
	}
	s.activa.Store(true)
	if err := s.Ready(context.Background()); err != nil {
		t.Fatalf("con la suscripción confirmada Ready debe ser nil, fue %v", err)
	}
}

// TestReadyIncluyeUltimoErrorSinCredenciales: si la primera suscripción nunca se
// confirma, Ready explica por qué. El cliente sale de una URL con usuario y clave
// hacia un puerto cerrado (sin Redis): ni el error de Ready ni el log deben
// llevar la clave ni la URL.
func TestReadyIncluyeUltimoErrorSinCredenciales(t *testing.T) {
	var logs bytes.Buffer // solo lo escribe la goroutine de Run, que se espera abajo
	previo := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(previo)

	opts, err := goredis.ParseURL("redis://usuario:clave-secreta@127.0.0.1:1/0")
	if err != nil {
		t.Fatal(err)
	}
	opts.MaxRetries = -1
	opts.DialTimeout = 200 * time.Millisecond
	rdb := goredis.NewClient(opts)
	defer func() { _ = rdb.Close() }()

	w, _ := Nueva(rdb).SubscribeBroadcast(nil)
	ctx, cancel := context.WithCancel(context.Background())
	hecho := make(chan error, 1)
	go func() { hecho <- w.Run(ctx) }()

	var msg string
	for fin := time.Now().Add(3 * time.Second); !strings.Contains(msg, "127.0.0.1:1"); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(fin) {
			t.Fatalf("Ready no incluyó la causa: %q", msg)
		}
		msg = w.Ready(ctx).Error()
	}
	cancel()
	<-hecho

	for nombre, texto := range map[string]string{"error de Ready": msg, "log": logs.String()} {
		if strings.Contains(texto, "clave-secreta") || strings.Contains(texto, "redis://") {
			t.Fatalf("%s filtra credenciales o URL: %s", nombre, texto)
		}
	}
	if !strings.Contains(logs.String(), "sin suscripción") {
		t.Fatalf("falta el WARN de corte en el log: %s", logs.String())
	}
}
