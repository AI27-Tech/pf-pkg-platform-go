package aws

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
)

// SQS es lo que el adaptador usa de SQS. *sqs.Client lo cumple.
type SQS interface {
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, opts ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

const (
	// loteMaximo es el máximo de mensajes por ReceiveMessage que permite SQS.
	loteMaximo = 10
	// esperaReintento es el tiempo entre intentos cuando ReceiveMessage falla. Run
	// no termina por eso: un worker que devuelve error tumba al RunGroup entero.
	esperaReintento = time.Second
	// plazoBorrado es lo que se espera para borrar o enviar a la DLQ cuando el
	// contexto ya se canceló: un handler que hizo commit debe poder acusar aun al
	// apagar.
	plazoBorrado = 5 * time.Second
	// grupoVenenoso es el grupo de la DLQ cuando el mensaje original no trae uno.
	grupoVenenoso = "venenoso"
)

// consumidor es el consumidor durable de UN módulo: implementa worker.Worker.
type consumidor struct {
	b          *Bus
	modulo     string
	cola       Cola
	superficie bus.Sensibilidad
	filtro     []string
	handler    bus.Handler

	mu        sync.Mutex
	ultimoErr error // último fallo de ReceiveMessage; nil si el último intento fue bien
}

func (c *consumidor) Name() string { return "bus-durable:" + c.modulo }

// Ready reporta sano mientras el último ReceiveMessage haya funcionado.
func (c *consumidor) Ready(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ultimoErr != nil {
		return fmt.Errorf("SQS no disponible para %q: %w", c.modulo, c.ultimoErr)
	}
	return nil
}

func (c *consumidor) anotarRecepcion(err error) {
	c.mu.Lock()
	c.ultimoErr = err
	c.mu.Unlock()
}

// Run recibe y entrega hasta que ctx se cancele y siempre devuelve nil. Un fallo de
// SQS se reintenta y se refleja en Ready.
//
// shortcut: un solo ciclo por consumidor (los mensajes de un lote se entregan en
// orden, uno tras otro), sube a varios ciclos o a un grupo por lote cuando la
// medición de un módulo muestre que no alcanza.
func (c *consumidor) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		out, err := c.b.sqs.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            ptr(c.cola.URL),
			MaxNumberOfMessages: loteMaximo,
			WaitTimeSeconds:     int32(c.b.cfg.EsperaLarga / time.Second),
			VisibilityTimeout:   int32(c.b.cfg.Visibilidad / time.Second),
			MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{
				sqstypes.MessageSystemAttributeNameApproximateReceiveCount,
				sqstypes.MessageSystemAttributeNameMessageGroupId,
			},
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.anotarRecepcion(err)
			select {
			case <-ctx.Done():
			case <-time.After(esperaReintento):
			}
			continue
		}
		c.anotarRecepcion(nil)
		c.entregarLote(ctx, out.Messages)
	}
	return nil
}

// entregarLote procesa los mensajes en el orden recibido. Si un mensaje falla, los
// siguientes de SU grupo se saltan (reaparecen tras la visibilidad) para no
// romper el orden por agregado; los de otros grupos siguen.
func (c *consumidor) entregarLote(ctx context.Context, mensajes []sqstypes.Message) {
	bloqueados := map[string]bool{}
	for _, m := range mensajes {
		if ctx.Err() != nil {
			return
		}
		grupo := m.Attributes[string(sqstypes.MessageSystemAttributeNameMessageGroupId)]
		if bloqueados[grupo] {
			continue
		}
		if !c.procesar(ctx, m, grupo) {
			bloqueados[grupo] = true
		}
	}
}

// procesar entrega un mensaje y lo acusa según el resultado. Devuelve false si el
// mensaje quedó en la cola para reintento (el grupo no debe avanzar).
func (c *consumidor) procesar(ctx context.Context, m sqstypes.Message, grupo string) bool {
	var s bus.Sobre
	if err := json.Unmarshal([]byte(ptrVal(m.Body)), &s); err != nil {
		return c.aCuarentena(ctx, m, grupo, "", "cuerpo ilegible")
	}
	if !c.b.reg.Allowed(s.Tipo, s.Version) {
		return c.aCuarentena(ctx, m, grupo, s.EventoID, "tipo o versión no registrado")
	}
	sens := s.Sensibilidad
	if sens == "" {
		sens = bus.SensibilidadAmplia
	}
	if sens != c.superficie {
		// Un sobre sensible en una cola amplia (o al revés) nunca llega al handler.
		return c.aCuarentena(ctx, m, grupo, s.EventoID, "superficie distinta a la de la cola")
	}
	if !c.acepta(s.Tipo) {
		// La política de filtro de SNS debió dejarlo fuera. Se acusa sin entregar.
		return c.borrar(ctx, m)
	}

	if err := c.handler(ctx, s); err != nil {
		if c.intento(m) >= c.b.cfg.MaxIntentos {
			return c.aCuarentena(ctx, m, grupo, s.EventoID, "agotó los intentos")
		}
		return false // reaparece al vencer la visibilidad
	}
	return c.borrar(ctx, m)
}

func (c *consumidor) acepta(tipo string) bool {
	if len(c.filtro) == 0 {
		return true
	}
	for _, t := range c.filtro {
		if t == tipo {
			return true
		}
	}
	return false
}

// intento es el número de entregas de este mensaje, contando la actual.
func (c *consumidor) intento(m sqstypes.Message) int {
	n, err := strconv.Atoi(m.Attributes[string(sqstypes.MessageSystemAttributeNameApproximateReceiveCount)])
	if err != nil {
		return 1
	}
	return n
}

// borrar acusa el mensaje. Si el borrado falla, el mensaje reaparece y se entrega
// otra vez: es lo que cubre la idempotencia del handler. Devuelve true porque el
// grupo puede avanzar (el handler ya hizo commit).
func (c *consumidor) borrar(ctx context.Context, m sqstypes.Message) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), plazoBorrado)
	defer cancel()
	if _, err := c.b.sqs.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      ptr(c.cola.URL),
		ReceiptHandle: m.ReceiptHandle,
	}); err != nil {
		c.b.cfg.Logger.Warn("bus/aws: no se pudo borrar un mensaje ya entregado; se entregará otra vez",
			"consumidor", c.modulo, "mensaje_id", ptrVal(m.MessageId), "error", err)
	}
	return true
}

// aCuarentena envía el mensaje a la DLQ y DESPUÉS lo borra de la cola (ADR 29 §4:
// la cuarentena se confirma antes de que el grupo avance). Si el envío falla, el
// mensaje se queda y se reintenta al reaparecer. El MessageId original sirve de
// MessageDeduplicationId: reintentar el envío no duplica el mensaje en la DLQ.
// Solo se anotan metadatos, nunca el payload.
func (c *consumidor) aCuarentena(ctx context.Context, m sqstypes.Message, grupo, eventoID, motivo string) bool {
	if grupo == "" {
		grupo = grupoVenenoso
	}
	envio, cancel := context.WithTimeout(context.WithoutCancel(ctx), plazoBorrado)
	defer cancel()
	if _, err := c.b.sqs.SendMessage(envio, &sqs.SendMessageInput{
		QueueUrl:               ptr(c.cola.DLQURL),
		MessageBody:            m.Body,
		MessageGroupId:         ptr(grupo),
		MessageDeduplicationId: m.MessageId,
	}); err != nil {
		c.b.cfg.Logger.Error("bus/aws: no se pudo enviar un mensaje a la DLQ; se reintentará",
			"consumidor", c.modulo, "mensaje_id", ptrVal(m.MessageId), "error", err)
		return false
	}
	if eventoID == "" {
		eventoID = ptrVal(m.MessageId)
	}
	c.b.registrarCuarentena(c.modulo, eventoID)
	c.b.cfg.Logger.Warn("bus/aws: sobre en cuarentena",
		"consumidor", c.modulo, "motivo", motivo, "evento_id", eventoID, "intento", c.intento(m))
	return c.borrar(ctx, m)
}

func ptrVal[T any](p *T) T {
	var cero T
	if p == nil {
		return cero
	}
	return *p
}
