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
	"fmt"

	goredis "github.com/redis/go-redis/v9"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
)

// prefijoBroadcast es el espacio de nombres de los canales de difusión; el mismo
// que usa bus/nats para sus sujetos. El canal completo es ai27.broadcast.<tipo>.
const prefijoBroadcast = "ai27.broadcast."

// tamanoBuffer es la capacidad del canal interno de cada suscriptor. Si el
// handler se queda atrás y se llena, go-redis descarta mensajes (no bloquea al
// broker): aceptable en difusión efímera, donde el latido delata un canal sordo.
const tamanoBuffer = 128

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
	return &suscriptor{rdb: d.rdb, handler: h}, nil
}

type suscriptor struct {
	rdb     goredis.UniversalClient
	handler bus.Handler
}

func (s *suscriptor) Name() string { return "bus-broadcast" }

// Ready reporta sano mientras Redis responda.
func (s *suscriptor) Ready(ctx context.Context) error {
	if err := s.rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis no disponible: %w", err)
	}
	return nil
}

// Run bloquea hasta que ctx se cancele. Espera la confirmación de la suscripción
// antes de leer, de modo que, al arrancar, lo publicado después de que Run
// avance ya se recibe. go-redis se reconecta y se vuelve a suscribir solo; lo
// publicado durante el corte se pierde por diseño.
func (s *suscriptor) Run(ctx context.Context) error {
	ps := s.rdb.PSubscribe(ctx, prefijoBroadcast+"*")
	defer func() { _ = ps.Close() }()

	if _, err := ps.Receive(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("suscribiendo a difusión: %w", err)
	}

	entregas := ps.Channel(goredis.WithChannelSize(tamanoBuffer))
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-entregas:
			if !ok {
				return nil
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
