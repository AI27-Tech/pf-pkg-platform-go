package redis

import (
	"context"
	"testing"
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
