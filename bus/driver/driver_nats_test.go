//go:build nats

// Pruebas del driver por defecto (NATS) contra un NATS real. Para correrlas:
//
//	docker run --rm -p 4222:4222 nats:2-alpine -js
//	NATS_URL=nats://127.0.0.1:4222 go test -tags nats ./bus/driver/
package driver

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
)

func urlNATS() string {
	if u := os.Getenv("NATS_URL"); u != "" {
		return u
	}
	return "nats://127.0.0.1:4222"
}

// Sin BUS_DRIVER, Abrir arma lo mismo que armaba core: un durable que es Publisher
// y Subscriber, y una conexión que es Broadcaster. Lo publicado llega, y el cierre
// deja de aceptar difusión.
func TestNATSPorDefectoEntregaYCierra(t *testing.T) {
	p, cerrar, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvNATSURL: urlNATS()}))
	if err != nil {
		t.Fatalf("Abrir: %v", err)
	}
	if p.Publisher == nil || p.Subscriber == nil || p.Broadcaster == nil {
		t.Fatalf("puertos incompletos: %+v", p)
	}

	// El durable y su stream persisten entre pruebas: solo cuenta el sobre de esta
	// (otras pruebas publican al mismo stream).
	id := "e-" + time.Now().Format("150405.000000")
	durable := make(chan string, 1)
	wd, err := p.Subscriber.Subscribe("driver-prueba", bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		if s.EventoID == id {
			durable <- s.EventoID
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	difusion := make(chan string, 1)
	wb, _ := p.Broadcaster.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error { difusion <- s.EventoID; return nil })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = wd.Run(ctx) }()
	go func() { _ = wb.Run(ctx) }()
	time.Sleep(300 * time.Millisecond)

	s := bus.Sobre{EventoID: id, Tipo: "viaje.creado", Version: 1, AgregadoID: "V-" + id, OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}
	if err := p.Publisher.Publish(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := p.Broadcaster.Broadcast(ctx, s); err != nil {
		t.Fatal(err)
	}
	for nombre, ch := range map[string]chan string{"durable": durable, "difusión": difusion} {
		select {
		case got := <-ch:
			if got != id {
				t.Errorf("%s: llegó %q", nombre, got)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s: no llegó el sobre", nombre)
		}
	}

	cancel()
	cerrar()
	// Cerrar drena y la conexión pasa a cerrada de forma asíncrona: se espera.
	limite := time.Now().Add(5 * time.Second)
	for p.Broadcaster.Broadcast(context.Background(), s) == nil {
		if time.Now().After(limite) {
			t.Fatal("tras cerrar, la difusión sigue funcionando: el cierre no cerró la conexión")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Un broker caído no debe filtrar la URL, que puede traer usuario y clave.
func TestNATSCaidoNoFiltraLaURL(t *testing.T) {
	_, _, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvNATSURL: "nats://usr:S3CRETO@127.0.0.1:1"}))
	if err == nil {
		t.Fatal("debió fallar con el broker caído")
	}
	if strings.Contains(err.Error(), "S3CRETO") {
		t.Errorf("el error repite la clave de NATS_URL: %v", err)
	}
}

// SinDifusion con NATS: el Broadcaster queda en nil, el bus durable funciona y el
// cierre sigue cerrando la conexión (que es la misma que serviría de Broadcaster).
func TestNATSSinDifusionPublicaYCierra(t *testing.T) {
	p, cerrar, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvNATSURL: urlNATS()}), SinDifusion())
	if err != nil {
		t.Fatalf("Abrir: %v", err)
	}
	if p.Broadcaster != nil {
		t.Error("el Broadcaster debe ser nil")
	}
	id := "sd-" + time.Now().Format("150405.000000")
	s := bus.Sobre{EventoID: id, Tipo: "viaje.creado", Version: 1, AgregadoID: "V-" + id, OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}
	if err := p.Publisher.Publish(context.Background(), s); err != nil {
		t.Fatalf("publicar: %v", err)
	}

	cerrar()
	limite := time.Now().Add(5 * time.Second)
	for p.Publisher.Publish(context.Background(), s) == nil {
		if time.Now().After(limite) {
			t.Fatal("tras cerrar, publicar sigue funcionando: el cierre no cerró la conexión")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
