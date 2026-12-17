package bus_test

import (
	"context"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus/memory"
)

// TestReemisorDifundeLoPublicado verifica el tramo del reemisor con el bus en
// memoria: lo publicado al canal durable sale por la difusión con sus campos
// intactos, y un tipo fuera del filtro no se difunde. No necesita broker.
func TestReemisorDifundeLoPublicado(t *testing.T) {
	reg := bus.NuevoRegistry([]bus.TipoRegistrado{
		{Tipo: "sesion.revocada", Version: 1},
		{Tipo: "viaje.estado_cambiado", Version: 1},
	})
	b := memory.Nuevo(reg, memory.Opciones{})

	llegadas := make(chan bus.Sobre, 4)
	wSub, err := b.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error {
		llegadas <- s
		return nil
	})
	if err != nil {
		t.Fatalf("suscribir difusión: %v", err)
	}
	wReemisor, err := bus.NuevoReemisor(b, b, "reemisor-broadcast", bus.SensibilidadAmplia, []string{"sesion.revocada"})
	if err != nil {
		t.Fatalf("nuevo reemisor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = wSub.Run(ctx) }()
	go func() { _ = wReemisor.Run(ctx) }()

	publicar := func(s bus.Sobre) {
		t.Helper()
		if err := b.Publish(ctx, s); err != nil {
			t.Fatalf("publicar %s: %v", s.EventoID, err)
		}
	}
	ahora := time.Now().UTC()
	publicar(bus.Sobre{EventoID: "ajeno-1", Tipo: "viaje.estado_cambiado", Version: 1, AgregadoID: "viaje-1", Sensibilidad: bus.SensibilidadAmplia, OcurridoEn: ahora, Payload: []byte(`{}`)})
	traza := map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	publicar(bus.Sobre{EventoID: "rev-1", Tipo: "sesion.revocada", Version: 1, AgregadoID: "sesion-abc", Sensibilidad: bus.SensibilidadAmplia, OcurridoEn: ahora, Payload: []byte(`{"sesion_id":"sesion-abc"}`), TraceContext: traza})

	select {
	case got := <-llegadas:
		if got.EventoID != "rev-1" || got.Tipo != "sesion.revocada" || got.AgregadoID != "sesion-abc" || string(got.Payload) != `{"sesion_id":"sesion-abc"}` {
			t.Fatalf("sobre difundido = %+v, no coincide con el publicado", got)
		}
		if got.Version != 1 || got.Sensibilidad != bus.SensibilidadAmplia || !got.OcurridoEn.Equal(ahora) {
			t.Fatalf("version, sensibilidad u ocurrido_en alterados: %+v", got)
		}
		if got.TraceContext["traceparent"] != traza["traceparent"] || len(got.TraceContext) != len(traza) {
			t.Fatalf("TraceContext = %v, se esperaba %v", got.TraceContext, traza)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("la difusión nunca llegó: el reemisor no difundió")
	}

	select {
	case got := <-llegadas:
		t.Fatalf("se difundió un sobre fuera del filtro: %s", got.EventoID)
	case <-time.After(300 * time.Millisecond):
	}
}
