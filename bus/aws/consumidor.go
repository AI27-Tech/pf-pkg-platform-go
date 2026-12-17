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
	// esperaReintento es el tiempo entre intentos cuando ReceiveMessage falla. Run
	// no termina por eso: un worker que devuelve error tumba al RunGroup entero.
	esperaReintento = time.Second
	// plazoAcuse es lo que se espera para borrar o enviar a la DLQ cuando el
	// contexto ya se canceló: un handler que hizo commit debe poder acusar aun al
	// apagar.
	plazoAcuse = 5 * time.Second
	// grupoVenenoso es el grupo de la DLQ cuando el mensaje original no trae uno.
	grupoVenenoso = "venenoso"
)

// consumidor es el consumidor durable de UN módulo: implementa worker.Worker. Un
// solo goroutine (Run) toca sus campos, salvo ultimoErr, que también lee Ready.
type consumidor struct {
	b          *Bus
	modulo     string
	cola       Cola
	superficie bus.Sensibilidad
	filtro     []string
	handler    bus.Handler

	mu        sync.Mutex
	ultimoErr error // último fallo de ReceiveMessage; nil si el último intento fue bien

	// porBorrar guarda los MessageId que ya están en la DLQ pero no se pudieron
	// borrar de la cola. Si reaparecen, solo se reintenta el borrado: el handler
	// no debe correr sobre un sobre que ya está en cuarentena. Vive en memoria, así
	// que la garantía dura mientras el proceso siga vivo: si se reinicia entre el
	// envío a la DLQ y el borrado, el handler vuelve a correr (es idempotente por
	// EventoID, ADR 34) y, pasada la ventana de deduplicación de 5 min, la DLQ puede
	// recibir un duplicado (el redrive la tolera, ADR 29 §4).
	porBorrar map[string]bool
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

// anotarRecepcion guarda el resultado del último ReceiveMessage y deja un log al
// cambiar de estado (no uno por intento, para no inundar con un fallo permanente).
func (c *consumidor) anotarRecepcion(err error) {
	c.mu.Lock()
	antes := c.ultimoErr
	c.ultimoErr = err
	c.mu.Unlock()
	switch {
	case err != nil && antes == nil:
		c.b.cfg.Logger.Error("bus/aws: ReceiveMessage falla; se reintenta cada segundo",
			"consumidor", c.modulo, "error", err)
	case err == nil && antes != nil:
		c.b.cfg.Logger.Info("bus/aws: ReceiveMessage se recuperó", "consumidor", c.modulo)
	}
}

// Run recibe y entrega hasta que ctx se cancele y siempre devuelve nil. Un fallo de
// SQS se reintenta y se refleja en Ready.
//
// Recibe UN mensaje por llamada. Con un lote, los mensajes que esperan su turno ya
// sumaron recepciones y siguen en vuelo: inflan el contador de intentos (un
// mensaje sano llegaría a la DLQ sin haber corrido) y pueden reaparecer mientras
// esta réplica aún procesa el lote, y entonces otra réplica correría el mismo
// grupo a la vez.
//
// shortcut: una llamada de SQS por mensaje y un solo ciclo por consumidor, sube a
// lotes o a varios ciclos cuando la medición de un módulo muestre que no alcanza.
func (c *consumidor) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		out, err := c.b.sqs.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            ptr(c.cola.URL),
			MaxNumberOfMessages: 1,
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
		for _, m := range out.Messages {
			c.procesar(ctx, m)
		}
	}
	return nil
}

// procesar entrega un mensaje y lo acusa según el resultado. Si el mensaje queda
// en la cola, reaparece al vencer la visibilidad y SQS FIFO no entrega otro de su
// grupo mientras tanto.
func (c *consumidor) procesar(ctx context.Context, m sqstypes.Message) {
	grupo := m.Attributes[string(sqstypes.MessageSystemAttributeNameMessageGroupId)]
	id := ptrVal(m.MessageId)
	if c.porBorrar[id] {
		if c.borrar(ctx, m) == nil {
			delete(c.porBorrar, id)
		}
		return
	}

	var s bus.Sobre
	if err := json.Unmarshal([]byte(ptrVal(m.Body)), &s); err != nil {
		c.aCuarentena(ctx, m, grupo, "", "cuerpo ilegible")
		return
	}
	if !c.b.reg.Allowed(s.Tipo, s.Version) {
		c.aCuarentena(ctx, m, grupo, s.EventoID, "tipo o versión no registrado")
		return
	}
	sens := s.Sensibilidad
	if sens == "" {
		sens = bus.SensibilidadAmplia
	}
	if sens != c.superficie {
		// Un sobre sensible en una cola amplia (o al revés) nunca llega al handler.
		c.aCuarentena(ctx, m, grupo, s.EventoID, "superficie distinta a la de la cola")
		return
	}
	if !c.acepta(s.Tipo) {
		// La política de filtro de SNS debió dejarlo fuera. Se acusa sin entregar.
		_ = c.borrar(ctx, m)
		return
	}

	// El handler corre con un plazo menor que la visibilidad: si tarda más, el
	// mensaje reaparecería y otra réplica lo entregaría mientras este sigue.
	hctx, cancel := context.WithTimeout(ctx, c.b.cfg.Visibilidad*4/5)
	err := c.handler(hctx, s)
	cancel()
	if err == nil {
		// El handler ya hizo commit. Si el borrado falla, el mensaje reaparece y se
		// entrega otra vez: lo cubre la idempotencia del handler.
		_ = c.borrar(ctx, m)
		return
	}
	if ctx.Err() != nil {
		// Se está apagando: el fallo es del cierre, no del sobre. No cuenta como
		// intento fallido ni lo manda a cuarentena.
		return
	}
	intento := c.intento(m)
	// Solo el tipo del error: el texto de un error del módulo podría traer datos del
	// sobre y los diagnósticos nunca llevan payload (ADR 29 §4).
	c.b.cfg.Logger.Warn("bus/aws: el handler falló",
		"consumidor", c.modulo, "evento_id", s.EventoID, "tipo", s.Tipo, "intento", intento, "error_tipo", fmt.Sprintf("%T", err))
	if intento >= c.b.cfg.MaxIntentos {
		c.aCuarentena(ctx, m, grupo, s.EventoID, "agotó los intentos")
	}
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

// borrar acusa el mensaje con un contexto propio: un handler que hizo commit debe
// poder acusar aunque ctx ya se haya cancelado por el apagado.
func (c *consumidor) borrar(ctx context.Context, m sqstypes.Message) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), plazoAcuse)
	defer cancel()
	_, err := c.b.sqs.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      ptr(c.cola.URL),
		ReceiptHandle: m.ReceiptHandle,
	})
	if err != nil {
		c.b.cfg.Logger.Warn("bus/aws: no se pudo borrar un mensaje; se reintentará al reaparecer",
			"consumidor", c.modulo, "mensaje_id", ptrVal(m.MessageId), "error", err)
	}
	return err
}

// aCuarentena envía el mensaje a la DLQ y DESPUÉS lo borra de la cola (ADR 29 §4:
// la cuarentena se confirma antes de que el grupo avance). Si el envío falla, el
// mensaje se queda y se reintenta al reaparecer. El MessageId original sirve de
// MessageDeduplicationId: reintentar el envío no duplica el mensaje en la DLQ
// dentro de la ventana de deduplicación de SNS y SQS (5 min). Si el envío funcionó
// y el borrado no, el MessageId queda en porBorrar y al reaparecer solo se
// reintenta el borrado. Solo se anotan metadatos, nunca el payload.
func (c *consumidor) aCuarentena(ctx context.Context, m sqstypes.Message, grupo, eventoID, motivo string) {
	if grupo == "" {
		grupo = grupoVenenoso
	}
	envio, cancel := context.WithTimeout(context.WithoutCancel(ctx), plazoAcuse)
	defer cancel()
	if _, err := c.b.sqs.SendMessage(envio, &sqs.SendMessageInput{
		QueueUrl:               ptr(c.cola.DLQURL),
		MessageBody:            m.Body,
		MessageGroupId:         ptr(grupo),
		MessageDeduplicationId: m.MessageId,
	}); err != nil {
		c.b.cfg.Logger.Error("bus/aws: no se pudo enviar un mensaje a la DLQ; se reintentará",
			"consumidor", c.modulo, "mensaje_id", ptrVal(m.MessageId), "error", err)
		return
	}
	if eventoID == "" {
		eventoID = ptrVal(m.MessageId)
	}
	c.b.registrarCuarentena(c.modulo, eventoID)
	c.b.cfg.Logger.Warn("bus/aws: sobre en cuarentena",
		"consumidor", c.modulo, "motivo", motivo, "evento_id", eventoID, "intento", c.intento(m))
	if c.borrar(ctx, m) != nil {
		if c.porBorrar == nil {
			c.porBorrar = map[string]bool{}
		}
		c.porBorrar[ptrVal(m.MessageId)] = true
	}
}

func ptrVal[T any](p *T) T {
	var cero T
	if p == nil {
		return cero
	}
	return *p
}
