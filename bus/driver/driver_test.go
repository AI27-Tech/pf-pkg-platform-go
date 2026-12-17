package driver

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
)

func entorno(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func registro() bus.Registry {
	return bus.NuevoRegistry([]bus.TipoRegistrado{{Tipo: "viaje.creado", Version: 1}})
}

func TestDriverDesconocidoFalla(t *testing.T) {
	_, _, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvDriver: "kafka"}))
	if err == nil || !strings.Contains(err.Error(), `BUS_DRIVER="kafka"`) {
		t.Fatalf("err = %v, se esperaba un error que nombre el valor", err)
	}
}

// Sin BUS_DRIVER se conserva el comportamiento de antes: NATS, y exige NATS_URL.
func TestPorDefectoEsNATSYExigeLaURL(t *testing.T) {
	_, _, err := Abrir(context.Background(), registro(), entorno(nil))
	if err == nil || !strings.Contains(err.Error(), "NATS_URL") {
		t.Fatalf("err = %v, se esperaba que pida NATS_URL", err)
	}
}

func TestAWSListaTodoLoQueFalta(t *testing.T) {
	_, _, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvDriver: "aws", EnvRedisURL: "redis://x"}))
	if err == nil {
		t.Fatal("debió fallar")
	}
	const esperado = "BUS_AWS_COLAS, BUS_AWS_TEMA_AMPLIA, BUS_AWS_TEMA_RESTRINGIDA"
	if !strings.Contains(err.Error(), esperado) || strings.Contains(err.Error(), "REDIS_URL") {
		t.Errorf("err = %q, se esperaba que listara (en orden) %q y no REDIS_URL", err, esperado)
	}
}

func TestLeerAWS(t *testing.T) {
	base := map[string]string{
		EnvAWSTemaAmplia: "arn:amplia", EnvAWSTemaRestringida: "arn:restringida", EnvRedisURL: "redis://h:6379/0",
		EnvAWSColas: `{"reportes":{"url":"https://sqs/reportes.fifo","dlq_url":"https://sqs/reportes-dlq.fifo"},"operacion":{"url":"u2","dlq_url":"d2"}}`,
	}
	cfg, redisURL, err := leerAWS(entorno(base), true)
	if err != nil {
		t.Fatalf("leerAWS: %v", err)
	}
	if cfg.TemaAmplia != "arn:amplia" || cfg.TemaRestringida != "arn:restringida" || redisURL != "redis://h:6379/0" {
		t.Errorf("config = %+v, redis = %q", cfg, redisURL)
	}
	if got := cfg.Colas["reportes"]; got.URL != "https://sqs/reportes.fifo" || got.DLQURL != "https://sqs/reportes-dlq.fifo" || len(cfg.Colas) != 2 {
		t.Errorf("colas = %+v", cfg.Colas)
	}

	casos := map[string]struct {
		colas string
		msg   string
	}{
		"no es JSON":       {`reportes=1`, "JSON de colas válido"},
		"sin colas":        {`{}`, "ninguna cola"},
		"cola sin DLQ":     {`{"reportes":{"url":"u"}}`, `"reportes" necesita url y dlq_url`},
		"cola sin url":     {`{"reportes":{"dlq_url":"d"}}`, `"reportes" necesita url y dlq_url`},
		"demasiado grande": {`{"x":"` + strings.Repeat("a", maxBytesColas) + `"}`, "excede"},
	}
	for nombre, c := range casos {
		t.Run(nombre, func(t *testing.T) {
			env := map[string]string{}
			for k, v := range base {
				env[k] = v
			}
			env[EnvAWSColas] = c.colas
			if _, _, err := leerAWS(entorno(env), true); err == nil || !strings.Contains(err.Error(), c.msg) {
				t.Errorf("err = %v, se esperaba que contuviera %q", err, c.msg)
			}
		})
	}
}

// El driver memory es solo para desarrollo, pero los tres puertos deben ser el mismo
// bus y funcionar: lo publicado llega al suscriptor durable y a la difusión.
func TestMemoryEntregaLosTresPuertos(t *testing.T) {
	p, cerrar, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvDriver: "memory"}))
	if err != nil {
		t.Fatal(err)
	}
	defer cerrar()

	durable := make(chan string, 1)
	wd, err := p.Subscriber.Subscribe("mod-a", bus.SensibilidadAmplia, nil, func(_ context.Context, s bus.Sobre) error {
		durable <- s.EventoID
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	difusion := make(chan string, 1)
	wb, err := p.Broadcaster.SubscribeBroadcast(func(_ context.Context, s bus.Sobre) error {
		difusion <- s.EventoID
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = wd.Run(ctx) }()
	go func() { _ = wb.Run(ctx) }()

	s := bus.Sobre{EventoID: "e1", Tipo: "viaje.creado", Version: 1, AgregadoID: "V1", OcurridoEn: time.Now().UTC(), Payload: []byte(`{}`)}
	if err := p.Publisher.Publish(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := p.Broadcaster.Broadcast(ctx, s); err != nil {
		t.Fatal(err)
	}
	for nombre, ch := range map[string]chan string{"durable": durable, "difusión": difusion} {
		select {
		case got := <-ch:
			if got != "e1" {
				t.Errorf("%s: llegó %q", nombre, got)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("%s: no llegó el sobre", nombre)
		}
	}
}

func TestRedisInvalidaNoFiltraLaClave(t *testing.T) {
	env := map[string]string{
		EnvDriver: "aws", EnvAWSTemaAmplia: "a", EnvAWSTemaRestringida: "r",
		EnvAWSColas: `{"x":{"url":"u","dlq_url":"d"}}`, EnvRedisURL: "redis://usr:S3CRETO@host:abc/0",
	}
	_, _, err := Abrir(context.Background(), registro(), entorno(env))
	if err == nil {
		t.Fatal("debió fallar con una URL de Redis mal formada")
	}
	if strings.Contains(err.Error(), "S3CRETO") || strings.Contains(err.Error(), "host:abc") {
		t.Errorf("el error repite la URL con su clave: %v", err)
	}
	if !strings.Contains(err.Error(), "REDIS_URL inválida") {
		t.Errorf("err = %v, se esperaba que nombrara REDIS_URL", err)
	}
}

func TestMemoryAvisaQueNoCruzaProcesos(t *testing.T) {
	var buf bytes.Buffer
	anterior := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(anterior)

	if _, _, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvDriver: "memory"})); err != nil {
		t.Fatal(err)
	}
	if l := buf.String(); !strings.Contains(l, "level=WARN") || !strings.Contains(l, "no cruza procesos") {
		t.Errorf("sin aviso de que memory no cruza procesos: %q", l)
	}
}

// SinDifusion: el servicio que no difunde no necesita Redis. Con aws, REDIS_URL deja
// de ser obligatoria, y con cualquier driver el Broadcaster queda en nil.
func TestSinDifusionNoPideRedis(t *testing.T) {
	base := map[string]string{
		EnvAWSTemaAmplia: "arn:amplia", EnvAWSTemaRestringida: "arn:restringida",
		EnvAWSColas: `{"procesamiento":{"url":"u","dlq_url":"d"}}`,
	}
	if _, _, err := leerAWS(entorno(base), false); err != nil {
		t.Errorf("sin difusión no debe pedir REDIS_URL: %v", err)
	}
	if _, _, err := leerAWS(entorno(base), true); err == nil || !strings.Contains(err.Error(), "REDIS_URL") {
		t.Errorf("con difusión sí debe pedir REDIS_URL: %v", err)
	}
}

func TestSinDifusionDejaElBroadcasterEnNil(t *testing.T) {
	p, cerrar, err := Abrir(context.Background(), registro(), entorno(map[string]string{EnvDriver: "memory"}), SinDifusion())
	if err != nil {
		t.Fatal(err)
	}
	defer cerrar()
	if p.Publisher == nil || p.Subscriber == nil {
		t.Error("el bus durable debe seguir entregándose")
	}
	if p.Broadcaster != nil {
		t.Error("con SinDifusion el Broadcaster debe quedar en nil")
	}
}

// Con SinDifusion, aws ignora REDIS_URL aunque venga: ni la valida ni la abre. Una
// URL inválida no da error ni se repite en ningún mensaje, y una válida pero
// inaccesible no hace fallar el arranque (no hay PING).
func TestSinDifusionIgnoraRedisURLPresente(t *testing.T) {
	for nombre, url := range map[string]string{
		"inválida con clave":   "redis://usr:S3CRETO@host:abc/0",
		"válida e inaccesible": "redis://127.0.0.1:1/0",
	} {
		t.Run(nombre, func(t *testing.T) {
			env := map[string]string{
				EnvDriver: "aws", EnvAWSTemaAmplia: "arn:amplia", EnvAWSTemaRestringida: "arn:restringida",
				EnvAWSColas: `{"procesamiento":{"url":"u","dlq_url":"d"}}`, EnvRedisURL: url,
			}
			p, cerrar, err := Abrir(context.Background(), registro(), entorno(env), SinDifusion())
			if err != nil {
				t.Fatalf("SinDifusion no debe tocar Redis: %v", err)
			}
			defer cerrar()
			if p.Broadcaster != nil || p.Publisher == nil || p.Subscriber == nil {
				t.Errorf("puertos = %+v", p)
			}
		})
	}
}
