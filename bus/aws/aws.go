// Package aws es el adaptador del puerto bus (Publisher y Subscriber durables)
// sobre SNS FIFO + SQS FIFO (ADR 37 §5, ADR 29), la contraparte de bus/nats en
// AWS. La difusión a todas las réplicas NO vive aquí: va por bus/redis.
//
// Forma de la infraestructura (la crea la infraestructura como código, no este
// paquete: el servicio solo necesita publicar, recibir, borrar y enviar a su
// DLQ, sin crear ni listar nada):
//
//   - Dos temas SNS FIFO, uno por superficie (amplia y restringida, ADR 28).
//   - Una cola SQS FIFO por consumidor durable (el módulo, DEC-057), con su DLQ
//     FIFO, suscrita al tema de su superficie con ENTREGA DE MENSAJE CRUDO (raw
//     message delivery): el cuerpo de la cola es el JSON del bus.Sobre, sin el
//     sobre de SNS. Un cuerpo que no es un Sobre se trata como venenoso.
//
// Cómo se traducen las garantías del puerto (las verifica bus/bustest):
//   - Orden por agregado: MessageGroupId = Registry.OrderingKey. Una cola FIFO no
//     entrega un mensaje de un grupo mientras otro del mismo grupo está en vuelo.
//   - Acuse tras commit: DeleteMessage solo cuando el handler devuelve nil. Se
//     recibe UN mensaje por llamada y el handler corre con un plazo menor que la
//     visibilidad: así ningún mensaje reaparece (y se entrega a otra réplica)
//     mientras esta lo procesa, y los intentos solo cuentan entregas reales.
//   - Reintentos y cuarentena: el adaptador cuenta las entregas con
//     ApproximateReceiveCount. Al fallar la entrega número MaxIntentos, envía el
//     mensaje a la DLQ y lo borra de la cola. La política de redrive de la cola
//     queda como red de seguridad, no como mecanismo.
//   - Venenoso (cuerpo ilegible, tipo/versión no registrado, superficie
//     distinta): a la DLQ ANTES de borrar y sin llamar al handler.
//   - Filtro por tipo: la política de filtro de SNS filtra en origen y el
//     consumidor vuelve a filtrar por filtroTipos.
//
// Entrega al menos una vez. La deduplicación efectiva es del handler con
// inbox.Registrar (ADR 34); la de SNS FIFO (EventoID, ventana corta) solo evita
// duplicados de un relay que se reinicia.
package aws

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
)

// SNS es lo que el adaptador usa de SNS. *sns.Client lo cumple.
type SNS interface {
	Publish(ctx context.Context, in *sns.PublishInput, opts ...func(*sns.Options)) (*sns.PublishOutput, error)
}

// Cola identifica la cola de un consumidor durable y su DLQ.
type Cola struct {
	URL    string
	DLQURL string
}

// Config son los datos que la infraestructura entrega al servicio.
type Config struct {
	// TemaAmplia y TemaRestringida son los ARN de los temas SNS FIFO por superficie.
	TemaAmplia      string
	TemaRestringida string
	// Colas indexa por nombre de consumidor durable (el módulo) su cola y su DLQ.
	Colas map[string]Cola
	// MaxIntentos es el número de entregas tras el cual un sobre que sigue
	// fallando va a cuarentena. Default 5 (ADR 29 §4).
	MaxIntentos int
	// Visibilidad es cuánto tarda en reaparecer un mensaje no borrado. El handler
	// corre con un plazo del 80 % de este valor: un handler más lento falla y se
	// reintenta. Default 30 s.
	Visibilidad time.Duration
	// EsperaLarga es la espera de cada ReceiveMessage (long polling). Default 20 s,
	// el máximo de SQS.
	EsperaLarga time.Duration
	// MaxSobreBytes es el tamaño máximo del cuerpo que se publica. Default 256 KiB,
	// el máximo por defecto de un mensaje SNS; sube hasta 1 MiB solo si el tema
	// tiene MaximumMessageSize igual. Un cuerpo es el JSON del Sobre: el Payload
	// ([]byte) viaja en base64, así que 256 KiB son unos 190 KiB de payload.
	MaxSobreBytes int
	// Logger recibe los eventos que el adaptador descarta o manda a cuarentena.
	// Nunca se escribe un payload. Default slog.Default().
	Logger *slog.Logger
}

const (
	maxIntentosPorDefecto = 5
	visibilidadPorDefecto = 30 * time.Second
	esperaLargaPorDefecto = 20 * time.Second
	maxSobrePorDefecto    = 256 * 1024
	// moduloProductor es la clave bajo la que se anota la cuarentena de lo que el
	// propio productor no pudo publicar (igual que bus/nats).
	moduloProductor = "productor"
)

func (c Config) conDefaults() Config {
	if c.MaxIntentos <= 0 {
		c.MaxIntentos = maxIntentosPorDefecto
	}
	if c.Visibilidad <= 0 {
		c.Visibilidad = visibilidadPorDefecto
	}
	if c.EsperaLarga <= 0 {
		c.EsperaLarga = esperaLargaPorDefecto
	}
	if c.MaxSobreBytes <= 0 {
		c.MaxSobreBytes = maxSobrePorDefecto
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Bus implementa bus.Publisher y bus.Subscriber sobre SNS y SQS.
type Bus struct {
	sns SNS
	sqs SQS
	reg bus.Registry
	cfg Config

	mu         sync.Mutex
	cuarentena map[string][]string // módulo -> EventoIDs en cuarentena
}

var (
	_ bus.Publisher  = (*Bus)(nil)
	_ bus.Subscriber = (*Bus)(nil)
)

// Nuevo construye el adaptador con los clientes ya abiertos (la raíz los crea con
// la configuración de AWS de su entorno), el Registry que aporta el módulo y la
// configuración de la infraestructura.
func Nuevo(snsCliente SNS, sqsCliente SQS, reg bus.Registry, cfg Config) *Bus {
	return &Bus{sns: snsCliente, sqs: sqsCliente, reg: reg, cfg: cfg.conDefaults(), cuarentena: map[string][]string{}}
}

// Publish entrega el sobre al tema de su superficie. Devuelve nil solo cuando SNS
// aceptó el mensaje, así el outbox.Relay marca la fila publicada con entrega
// garantizada. Un fallo del transporte se devuelve como error y el relay
// reintenta.
//
// Lo que no se puede publicar nunca (tipo/versión no registrado, sin EventoID ni
// clave de orden, o más grande que MaxSobreBytes) va a cuarentena del productor y
// devuelve nil. Devolver error ahí haría que el relay lo reintente para siempre y
// bloquee la outbox del módulo (su barrido se detiene en el primer error). Ese
// descarte es una pérdida visible solo por el log de error y Cuarentena().
func (b *Bus) Publish(ctx context.Context, s bus.Sobre) error {
	if s.Sensibilidad == "" {
		s.Sensibilidad = bus.SensibilidadAmplia
	}
	if s.Sensibilidad != bus.SensibilidadAmplia && s.Sensibilidad != bus.SensibilidadRestringida {
		b.descartarDelProductor(s, "sensibilidad desconocida", 0)
		return nil
	}
	tema, err := b.tema(s.Sensibilidad) // sin tema = error de configuración, no del sobre
	if err != nil {
		return err
	}

	if !b.reg.Allowed(s.Tipo, s.Version) {
		b.descartarDelProductor(s, "tipo o versión no registrado", 0)
		return nil
	}
	grupo := b.reg.OrderingKey(s)
	if !idFIFOValido(grupo) || !idFIFOValido(s.EventoID) {
		b.descartarDelProductor(s, "clave de orden o EventoID inválido para SNS FIFO", 0)
		return nil
	}

	cuerpo, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("serializando sobre %q: %w", s.EventoID, err)
	}
	version := strconv.Itoa(s.Version)
	// El límite de SNS cuenta también los atributos del mensaje (nombre, tipo y valor).
	tamano := len(cuerpo) + len(atributoTipo) + len("String") + len(s.Tipo) + len(atributoVersion) + len("Number") + len(version)
	if tamano > b.cfg.MaxSobreBytes {
		b.descartarDelProductor(s, "excede MaxSobreBytes", tamano)
		return nil
	}

	_, err = b.sns.Publish(ctx, &sns.PublishInput{
		TopicArn:               ptr(tema),
		Message:                ptr(string(cuerpo)),
		MessageGroupId:         ptr(grupo),
		MessageDeduplicationId: ptr(s.EventoID),
		MessageAttributes: map[string]snstypes.MessageAttributeValue{
			// La política de filtro de cada suscripción filtra por "tipo".
			atributoTipo:    {DataType: ptr("String"), StringValue: ptr(s.Tipo)},
			atributoVersion: {DataType: ptr("Number"), StringValue: ptr(version)},
		},
	})
	if err != nil {
		return fmt.Errorf("publicando %q en %q: %w", s.EventoID, tema, err)
	}
	return nil
}

// Nombres de los atributos de mensaje que la infraestructura usa en sus políticas
// de filtro de SNS.
const (
	atributoTipo    = "tipo"
	atributoVersion = "version"
)

// idFIFOValido indica si un MessageGroupId o MessageDeduplicationId lo acepta SNS
// FIFO: de 1 a 128 caracteres ASCII imprimibles sin espacio (alfanuméricos y
// signos de puntuación). Una clave de orden con espacio o acentos se rechaza
// siempre: se descarta en el productor en lugar de reintentarla para siempre.
func idFIFOValido(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

func (b *Bus) tema(sens bus.Sensibilidad) (string, error) {
	var tema string
	switch sens {
	case bus.SensibilidadAmplia:
		tema = b.cfg.TemaAmplia
	case bus.SensibilidadRestringida:
		tema = b.cfg.TemaRestringida
	default:
		return "", fmt.Errorf("sensibilidad %q desconocida", sens)
	}
	if tema == "" {
		return "", fmt.Errorf("sin tema SNS configurado para la superficie %q", sens)
	}
	return tema, nil
}

// descartarDelProductor anota el EventoID en la cuarentena del productor y deja
// un log de error con metadatos (nunca el payload).
func (b *Bus) descartarDelProductor(s bus.Sobre, motivo string, bytes int) {
	b.registrarCuarentena(moduloProductor, s.EventoID)
	b.cfg.Logger.Error("bus/aws: sobre descartado en el productor, no se publicó",
		"motivo", motivo, "evento_id", s.EventoID, "tipo", s.Tipo, "version", s.Version, "bytes", bytes)
}

// Cuarentena devuelve todos los EventoID en cuarentena, de todos los módulos
// (hook para bus/bustest). Es en memoria: la cuarentena durable de un consumidor
// es su DLQ.
func (b *Bus) Cuarentena() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, ids := range b.cuarentena {
		out = append(out, ids...)
	}
	return out
}

// maxCuarentenaEnMemoria acota la lista por módulo: una tormenta de descartes no
// debe crecer sin tope. Se conservan los más recientes.
const maxCuarentenaEnMemoria = 1000

func (b *Bus) registrarCuarentena(modulo, eventoID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ids := append(b.cuarentena[modulo], eventoID)
	if len(ids) > maxCuarentenaEnMemoria {
		ids = ids[len(ids)-maxCuarentenaEnMemoria:]
	}
	b.cuarentena[modulo] = ids
}

// Subscribe crea el consumidor durable del módulo durableName sobre la superficie
// dada. Falla si no hay cola ni DLQ configuradas para ese nombre. El worker lo
// arranca la raíz en su RunGroup.
func (b *Bus) Subscribe(durableName string, superficie bus.Sensibilidad, filtroTipos []string, h bus.Handler) (worker.Worker, error) {
	if durableName == "" {
		return nil, fmt.Errorf("durableName no debe estar vacío")
	}
	if superficie != bus.SensibilidadAmplia && superficie != bus.SensibilidadRestringida {
		return nil, fmt.Errorf("sensibilidad %q desconocida", superficie)
	}
	cola, ok := b.cfg.Colas[durableName]
	if !ok || cola.URL == "" || cola.DLQURL == "" {
		return nil, fmt.Errorf("sin cola o DLQ configuradas para el consumidor %q", durableName)
	}
	return &consumidor{b: b, modulo: durableName, cola: cola, superficie: superficie, filtro: filtroTipos, handler: h}, nil
}

func ptr[T any](v T) *T { return &v }
