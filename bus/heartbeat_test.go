package bus_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus/memory"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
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

// difusorFalla cuenta los intentos y siempre falla, como un Broadcaster con la
// conexión caída.
type difusorFalla struct {
	mu sync.Mutex
	n  int
}

func (d *difusorFalla) Broadcast(context.Context, bus.Sobre) error {
	d.mu.Lock()
	d.n++
	d.mu.Unlock()
	return context.DeadlineExceeded
}

func (d *difusorFalla) SubscribeBroadcast(bus.Handler) (worker.Worker, error) { return nil, nil }

func (d *difusorFalla) intentos() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n
}

// TestEmisorSigueSiBroadcastFalla: un fallo de Broadcast no detiene el emisor; el
// próximo tick reintenta (la ausencia de latido es lo que el consumidor lee como
// canal obsoleto).
func TestEmisorSigueSiBroadcastFalla(t *testing.T) {
	d := &difusorFalla{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = bus.NuevoEmisorHeartbeat(d, 10*time.Millisecond).Run(ctx) }()

	limite := time.Now().Add(2 * time.Second)
	for d.intentos() < 3 {
		if time.Now().After(limite) {
			t.Fatalf("el emisor se detuvo tras %d intentos fallidos", d.intentos())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestContratoDelLatido fija los valores que los consumidores reconocen: el Tipo
// reservado, el periodo por defecto (tres latidos perdidos cruzan el umbral de
// 15 s de ADR 26 §5) y el nombre del worker en readiness.
func TestContratoDelLatido(t *testing.T) {
	if bus.TipoHeartbeat != "bus.heartbeat" {
		t.Errorf("TipoHeartbeat = %q, se esperaba bus.heartbeat", bus.TipoHeartbeat)
	}
	if bus.IntervaloHeartbeatPorDefecto != 5*time.Second {
		t.Errorf("IntervaloHeartbeatPorDefecto = %v, se esperaba 5s", bus.IntervaloHeartbeatPorDefecto)
	}
	if n := bus.NuevoEmisorHeartbeat(&difusorFalla{}, 0).Name(); n != "bus-heartbeat" {
		t.Errorf("Name = %q, se esperaba bus-heartbeat", n)
	}
}
