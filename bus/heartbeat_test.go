package bus_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus/memory"
)

// TestHeartbeatLlegaPorBroadcast verifica que el emisor difunde latidos
// periódicos con el Tipo reservado y sensibilidad restringida, y que un
// suscriptor de la difusión los recibe. Sin broker: usa bus/memory.
func TestHeartbeatLlegaPorBroadcast(t *testing.T) {
	b := memory.Nuevo(bus.NuevoRegistry(nil), memory.Opciones{})

	var mu sync.Mutex
	var recibidos []bus.Sobre
	wSub, err := b.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error {
		mu.Lock()
		recibidos = append(recibidos, s)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("suscribir: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = wSub.Run(ctx) }()
	go func() { _ = bus.NuevoEmisorHeartbeat(b, 20*time.Millisecond).Run(ctx) }()

	deadline := time.After(3 * time.Second)
	for {
		mu.Lock()
		n := len(recibidos)
		mu.Unlock()
		if n >= 3 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("llegaron %d latidos, se esperaban al menos 3", n)
		case <-time.After(10 * time.Millisecond):
		}
	}

	mu.Lock()
	defer mu.Unlock()
	for _, s := range recibidos {
		if s.Tipo != bus.TipoHeartbeat || s.Sensibilidad != bus.SensibilidadRestringida || s.OcurridoEn.IsZero() {
			t.Fatalf("latido inesperado: %+v", s)
		}
	}
}

// TestEmisorDrenaAlCancelar verifica que Run devuelve nil al cancelar el ctx
// (contrato de worker.Worker), sin colgarse.
func TestEmisorDrenaAlCancelar(t *testing.T) {
	b := memory.Nuevo(bus.NuevoRegistry(nil), memory.Opciones{})
	ctx, cancel := context.WithCancel(context.Background())
	hecho := make(chan error, 1)
	go func() { hecho <- bus.NuevoEmisorHeartbeat(b, 20*time.Millisecond).Run(ctx) }()
	time.Sleep(60 * time.Millisecond)
	cancel()

	select {
	case err := <-hecho:
		if err != nil {
			t.Errorf("Run debió devolver nil al cancelar, devolvió %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run no drenó al cancelar el contexto")
	}
}
