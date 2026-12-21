// Package redis es el adaptador del puerto bus.Broadcaster sobre Redis pub/sub
// (ElastiCache/Valkey en AWS, ADR 37 §5): la difusión de sesion.revocada a
// TODAS las réplicas vivas (ADR 26 §3, ADR 29 §3). Es el equivalente de
// bus/nats/broadcast.go.
//
// Es fan-out EFÍMERO, igual que en NATS: una réplica que no esté suscrita en el
// instante de la difusión no la recibe, y así debe ser. Una réplica nueva o que
// se reconecta converge por snapshot y cursor (ADR 26), y la frescura del canal
// la dan los latidos (bus.NuevoEmisorHeartbeat). Por eso no hay Registry, clave
// de orden, cuarentena ni reintentos.
//
// El consumidor durable (Publisher/Subscriber) NO vive aquí: va por SNS/SQS
// (bus/aws, E0-T13).
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
)

// prefijoBroadcast es el espacio de nombres de los canales de difusión; el mismo
// que usa bus/nats para sus sujetos. El canal completo es ai27.broadcast.<tipo>.
const prefijoBroadcast = "ai27.broadcast."

// tamanoBuffer es la capacidad del canal interno de cada suscriptor y
// esperaEnvio cuánto espera go-redis a que el handler libere un lugar antes de
// descartar el mensaje (por defecto serían 60 s con el lector bloqueado). En
// difusión efímera descartar es aceptable: el latido delata un canal sordo.
const (
	tamanoBuffer = 128
	esperaEnvio  = time.Second
)

// esperaReintento es el tiempo entre intentos de suscripción cuando Redis no
// responde al arrancar o la suscripción se cae. Run no termina por eso: un
// worker que devuelve error tumba al RunGroup entero, y Redis caído al arranque
// no debe apagar los demás workers (bus/nats tampoco falla en ese caso).
const esperaReintento = time.Second

// intervaloSalud y esperaSalud gobiernan el sondeo que detecta y registra un
// corte de Redis ya con la suscripción activa. go-redis se reconecta y se vuelve
// a suscribir solo y NO reporta el corte (descarta el error de Receive), así que
// sin este sondeo el corte no deja rastro. Solo registra: no afecta a Ready.
const (
	intervaloSalud = 5 * time.Second
	esperaSalud    = 2 * time.Second
)

func canalBroadcast(tipo string) string { return prefijoBroadcast + tipo }

// Difusion implementa bus.Broadcaster sobre un cliente Redis. No es dueña del
// cliente: quien lo abrió lo cierra.
type Difusion struct {
	rdb goredis.UniversalClient
}

var _ bus.Broadcaster = (*Difusion)(nil)

// Nueva envuelve un cliente go-redis ya abierto (el de platform-go/redis, su
// campo Client, o uno propio). Acepta cliente simple, de clúster o de sentinel.
func Nueva(rdb goredis.UniversalClient) *Difusion {
	return &Difusion{rdb: rdb}
}

// Broadcast publica el sobre en el canal de su tipo. Entrega a cada réplica
// suscrita en este instante; no espera acuse ni persiste. Un error aquí es de
// publicación (conexión caída), no de entrega extremo a extremo.
func (d *Difusion) Broadcast(ctx context.Context, s bus.Sobre) error {
	datos, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("serializando sobre %q: %w", s.EventoID, err)
	}
	if err := d.rdb.Publish(ctx, canalBroadcast(s.Tipo), datos).Err(); err != nil {
		return fmt.Errorf("publicando difusión de %q: %w", s.Tipo, err)
	}
	return nil
}

// SubscribeBroadcast crea un consumidor efímero de la difusión: se suscribe al
// patrón ai27.broadcast.* y entrega cada sobre al handler. La raíz lo arranca en
// su RunGroup; al cancelar el contexto se desuscribe y devuelve nil.
func (d *Difusion) SubscribeBroadcast(h bus.Handler) (worker.Worker, error) {
	return &suscriptor{rdb: d.rdb, handler: h, salud: intervaloSalud}, nil
}

type suscriptor struct {
	rdb     goredis.UniversalClient
	handler bus.Handler
	salud   time.Duration // intervalo del sondeo de salud; las pruebas lo acortan

	// activa pasa a true cuando Redis confirma la primera suscripción y ya no
	// vuelve a false: es lo que Ready reporta.
	activa atomic.Bool
	// ultimoError es la causa del último fallo antes de la primera confirmación;
	// Ready la incluye porque el log sale una sola vez por racha y bff no loggea.
	ultimoError atomic.Pointer[error]
	// cortado lo usan solo Run y servir (misma goroutine): hay un corte ya
	// registrado y falta registrar la recuperación.
	cortado bool
}

func (s *suscriptor) Name() string { return "bus-broadcast" }

// Ready falla hasta que Redis confirma la primera suscripción: una réplica no
// debe recibir tráfico sin canal de revocación al arrancar (ADR 26 §4). Desde
// entonces reporta sano aunque Redis se caiga. Un corte posterior no retira a la
// réplica del balanceador: la degradación la expresa la frescura del canal (sin
// latido en 15 s cada consumidor consulta a identidad, fail-closed, ADR 26 §5),
// y retirar la réplica dejaría sin servicio justo al fallback. No consulta a
// Redis, así que nunca se bloquea con un Redis lento.
func (s *suscriptor) Ready(context.Context) error {
	if !s.activa.Load() {
		if e := s.ultimoError.Load(); e != nil {
			return fmt.Errorf("difusión Redis: suscripción aún sin confirmar: %w", *e)
		}
		return errors.New("difusión Redis: suscripción aún sin confirmar")
	}
	return nil
}

// Run bloquea hasta que ctx se cancele y siempre devuelve nil. Si Redis no
// responde o la suscripción se cae, reintenta cada esperaReintento; antes de la
// primera suscripción Ready reporta el fallo, después solo se registra el corte
// y su recuperación. Espera la confirmación de la suscripción antes de
// leer, de modo que lo publicado después de que se confirma ya se recibe. go-redis
// se reconecta y se vuelve a suscribir solo; lo publicado durante un corte se
// pierde por diseño.
func (s *suscriptor) Run(ctx context.Context) error {
	for {
		s.servir(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(esperaReintento):
		}
	}
}

// servir mantiene una suscripción hasta que ctx se cancele o falle.
func (s *suscriptor) servir(ctx context.Context) {
	ps := s.rdb.PSubscribe(ctx, prefijoBroadcast+"*")
	defer func() { _ = ps.Close() }()

	if _, err := ps.Receive(ctx); err != nil {
		s.corte(ctx, err)
		return
	}
	s.activa.Store(true)
	s.recuperado()

	entregas := ps.Channel(goredis.WithChannelSize(tamanoBuffer), goredis.WithChannelSendTimeout(esperaEnvio))
	sondeo := time.NewTicker(s.salud)
	defer sondeo.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sondeo.C:
			pctx, cancelar := context.WithTimeout(ctx, esperaSalud)
			err := s.rdb.Ping(pctx).Err()
			cancelar()
			if err != nil {
				s.corte(ctx, err)
			} else {
				s.recuperado()
			}
		case msg, ok := <-entregas:
			if !ok {
				s.corte(ctx, errors.New("canal de suscripción cerrado"))
				return
			}
			var sobre bus.Sobre
			if err := json.Unmarshal([]byte(msg.Payload), &sobre); err != nil {
				// Un mensaje ilegible no debe tumbar al worker: se descarta.
				// No hay cuarentena en fan-out efímero.
				continue
			}
			_ = s.handler(ctx, sobre)
		}
	}
}

// corte registra una sola vez por racha el fallo de Redis con su causa. El error
// de go-redis nombra host y puerto, nunca la URL ni la clave.
func (s *suscriptor) corte(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	if !s.activa.Load() {
		s.ultimoError.Store(&err)
	}
	if s.cortado {
		return
	}
	s.cortado = true
	if s.activa.Load() {
		slog.Warn("difusión Redis: se perdió la conexión; la réplica sigue lista y la frescura del canal decide el fallback a identidad (ADR 26 §5)", "error", err)
		return
	}
	slog.Warn("difusión Redis: sin suscripción; la réplica sigue no lista hasta confirmarla", "error", err)
}

// recuperado registra el fin de una racha de fallos.
func (s *suscriptor) recuperado() {
	if s.cortado {
		s.cortado = false
		slog.Info("difusión Redis: conexión restablecida")
	}
}
