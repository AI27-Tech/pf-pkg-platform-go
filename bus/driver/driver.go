// Package driver elige el adaptador del bus al arrancar un servicio (E0-T13). Los
// tres desplegables que usan el bus (core, mensajeria y realtime) necesitan lo
// mismo: leer qué transporte toca y entregar los tres puertos del bus. Este
// paquete lo hace una vez, para que ninguno repita la lectura de variables ni la
// construcción de los clientes de AWS.
//
// Lee estas variables de entorno (las entrega el despliegue; ver el CHANGELOG):
//
//	BUS_DRIVER                "nats" (default, el comportamiento de antes), "aws" o "memory"
//	NATS_URL                  con "nats": URL del broker
//	BUS_AWS_TEMA_AMPLIA       con "aws": ARN del tema SNS FIFO de la superficie amplia
//	BUS_AWS_TEMA_RESTRINGIDA  con "aws": ARN del tema SNS FIFO de la superficie restringida
//	BUS_AWS_COLAS             con "aws": JSON {"<consumidor>": {"url": "...", "dlq_url": "..."}}
//	REDIS_URL                 con "aws": Redis (ElastiCache) de la difusión a las réplicas
//
// Con "aws", las credenciales y la región salen de la cadena estándar de AWS
// (rol de la tarea, AWS_REGION). "memory" es solo para desarrollo y pruebas: no
// cruza procesos.
//
// Importar este paquete compila todos los adaptadores. Un servicio que solo use
// uno puede construirlo directo con bus/nats, bus/aws o bus/redis.
package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	goredis "github.com/redis/go-redis/v9"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	busaws "github.com/AI27-Tech/pf-pkg-platform-go/bus/aws"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus/memory"
	busnats "github.com/AI27-Tech/pf-pkg-platform-go/bus/nats"
	busredis "github.com/AI27-Tech/pf-pkg-platform-go/bus/redis"
)

// Nombres de las variables de entorno.
const (
	EnvDriver             = "BUS_DRIVER"
	EnvNATSURL            = "NATS_URL"
	EnvAWSTemaAmplia      = "BUS_AWS_TEMA_AMPLIA"
	EnvAWSTemaRestringida = "BUS_AWS_TEMA_RESTRINGIDA"
	EnvAWSColas           = "BUS_AWS_COLAS"
	EnvRedisURL           = "REDIS_URL"
)

const (
	driverNATS    = "nats"
	driverAWS     = "aws"
	driverMemoria = "memory"
	// maxBytesColas acota BUS_AWS_COLAS: es JSON de entorno, no un archivo.
	maxBytesColas = 64 * 1024
)

// Puertos son los tres puertos del bus que la raíz reparte entre sus módulos:
// el Publisher y el Subscriber durables (el outbox y los consumidores) y el
// Broadcaster de la difusión a todas las réplicas.
type Puertos struct {
	Publisher   bus.Publisher
	Subscriber  bus.Subscriber
	Broadcaster bus.Broadcaster
}

// Opcion ajusta Abrir.
type Opcion func(*opciones)

type opciones struct{ sinDifusion bool }

// SinDifusion es para el servicio que solo usa el bus durable (publicar su outbox y
// consumir) y nunca difunde a las réplicas, como tracking: Puertos.Broadcaster
// queda en nil con cualquier driver y con "aws" no se pide ni se abre Redis
// (REDIS_URL deja de ser obligatoria).
func SinDifusion() Opcion { return func(o *opciones) { o.sinDifusion = true } }

// Abrir construye los puertos del bus según BUS_DRIVER. getenv suele ser
// os.Getenv; se inyecta para probar sin tocar el entorno. Devuelve un cierre que
// drena y cierra las conexiones al apagar. Falla al arrancar si el transporte no
// responde (el bus es parte del camino de datos) o si falta configuración, y lista
// todo lo que falta de una vez.
func Abrir(ctx context.Context, reg bus.Registry, getenv func(string) string, opts ...Opcion) (Puertos, func(), error) {
	var o opciones
	for _, f := range opts {
		f(&o)
	}
	p, cerrar, err := abrir(ctx, reg, getenv, o)
	if err == nil && o.sinDifusion {
		p.Broadcaster = nil
	}
	return p, cerrar, err
}

func abrir(ctx context.Context, reg bus.Registry, getenv func(string) string, o opciones) (Puertos, func(), error) {
	d := strings.TrimSpace(getenv(EnvDriver))
	if d == "" {
		d = driverNATS
	}
	switch d {
	case driverNATS:
		return abrirNATS(reg, getenv)
	case driverAWS:
		return abrirAWS(ctx, reg, getenv, o)
	case driverMemoria:
		// En producción el outbox marcaría como publicado lo que nunca sale del proceso.
		slog.Warn("BUS_DRIVER=memory: el bus no cruza procesos; solo para desarrollo y pruebas")
		b := memory.Nuevo(reg, memory.Opciones{})
		return Puertos{Publisher: b, Subscriber: b, Broadcaster: b}, func() {}, nil
	default:
		return Puertos{}, func() {}, fmt.Errorf("%s=%q desconocido: use %q, %q o %q", EnvDriver, d, driverNATS, driverAWS, driverMemoria)
	}
}

func abrirNATS(reg bus.Registry, getenv func(string) string) (Puertos, func(), error) {
	url := getenv(EnvNATSURL)
	if url == "" {
		return Puertos{}, func() {}, fmt.Errorf("%s=%s requiere %s", EnvDriver, driverNATS, EnvNATSURL)
	}
	conexion, err := busnats.Conectar(url)
	if err != nil {
		return Puertos{}, func() {}, fmt.Errorf("conectar al bus: %w", err)
	}
	durable, err := busnats.Nuevo(conexion, reg, busnats.OpcionesDurable{})
	if err != nil {
		_ = conexion.Cerrar()
		return Puertos{}, func() {}, fmt.Errorf("construir bus durable: %w", err)
	}
	return Puertos{Publisher: durable, Subscriber: durable, Broadcaster: conexion},
		func() { _ = conexion.Cerrar() }, nil
}

// colaJSON es la forma de cada cola en BUS_AWS_COLAS.
type colaJSON struct {
	URL    string `json:"url"`
	DLQURL string `json:"dlq_url"`
}

func abrirAWS(ctx context.Context, reg bus.Registry, getenv func(string) string, o opciones) (Puertos, func(), error) {
	cfg, redisURL, err := leerAWS(getenv, !o.sinDifusion)
	if err != nil {
		return Puertos{}, func() {}, err
	}

	awsCfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Puertos{}, func() {}, fmt.Errorf("cargar la configuración de AWS: %w", err)
	}
	if o.sinDifusion {
		b := busaws.Nuevo(sns.NewFromConfig(awsCfg), sqs.NewFromConfig(awsCfg), reg, cfg)
		return Puertos{Publisher: b, Subscriber: b}, func() {}, nil
	}
	opts, err := goredis.ParseURL(redisURL)
	if err != nil {
		// Sin el error de ParseURL: repite la URL completa, con su clave.
		return Puertos{}, func() {}, fmt.Errorf("%s inválida: se espera redis://[usuario:clave@]host:puerto/db o rediss://...", EnvRedisURL)
	}
	rdb := goredis.NewClient(opts)
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return Puertos{}, func() {}, fmt.Errorf("conectar a Redis para la difusión: %w", err)
	}

	b := busaws.Nuevo(sns.NewFromConfig(awsCfg), sqs.NewFromConfig(awsCfg), reg, cfg)
	return Puertos{Publisher: b, Subscriber: b, Broadcaster: busredis.Nueva(rdb)},
		func() { _ = rdb.Close() }, nil
}

// leerAWS valida y arma la configuración de bus/aws. Es pura (sin red) para
// probarla; devuelve también la URL de Redis.
func leerAWS(getenv func(string) string, conRedis bool) (busaws.Config, string, error) {
	var faltan []string
	tema1, tema2 := getenv(EnvAWSTemaAmplia), getenv(EnvAWSTemaRestringida)
	colasJSON, redisURL := getenv(EnvAWSColas), getenv(EnvRedisURL)
	for nombre, valor := range map[string]string{
		EnvAWSTemaAmplia: tema1, EnvAWSTemaRestringida: tema2, EnvAWSColas: colasJSON, EnvRedisURL: redisURL,
	} {
		if valor == "" && (nombre != EnvRedisURL || conRedis) {
			faltan = append(faltan, nombre)
		}
	}
	if len(faltan) > 0 {
		sort.Strings(faltan) // el recorrido del mapa no tiene orden
		return busaws.Config{}, "", fmt.Errorf("%s=%s requiere %s", EnvDriver, driverAWS, strings.Join(faltan, ", "))
	}

	if len(colasJSON) > maxBytesColas {
		return busaws.Config{}, "", fmt.Errorf("%s excede %d bytes", EnvAWSColas, maxBytesColas)
	}
	var colas map[string]colaJSON
	if err := json.Unmarshal([]byte(colasJSON), &colas); err != nil {
		return busaws.Config{}, "", fmt.Errorf("%s no es un JSON de colas válido: %w", EnvAWSColas, err)
	}
	if len(colas) == 0 {
		return busaws.Config{}, "", fmt.Errorf("%s no declara ninguna cola", EnvAWSColas)
	}
	cfg := busaws.Config{TemaAmplia: tema1, TemaRestringida: tema2, Colas: make(map[string]busaws.Cola, len(colas))}
	for nombre, c := range colas {
		if c.URL == "" || c.DLQURL == "" {
			return busaws.Config{}, "", fmt.Errorf("%s: la cola %q necesita url y dlq_url", EnvAWSColas, nombre)
		}
		cfg.Colas[nombre] = busaws.Cola{URL: c.URL, DLQURL: c.DLQURL}
	}
	return cfg, redisURL, nil
}
