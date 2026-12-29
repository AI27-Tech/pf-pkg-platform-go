# CHANGELOG

## 2026-12-23 23:30 — auth: varias audiencias, `client_id`, `ConTokenUseAccess` y `ConEmisor` (E4-T12, DEC-188 #2)

**Resumen:** el verificador acepta el access token de un user pool de Cognito sin conocer al proveedor. La audiencia técnica de `NewVerifier` acepta una lista separada por comas (`JWT_AUDIENCE=cliente-a,cliente-b`) y el token pasa si su `aud` es cualquiera de ellas; si el token no trae `aud`, se compara su `client_id` (RFC 9068), que es donde el access token de Cognito identifica al cliente. Dos opciones nuevas: `ConTokenUseAccess()` rechaza el token sin `token_use = access` (el ID token trae `aud` igual al cliente y no debe pasar como access token) y `ConEmisor(iss)` exige el `iss`. Sirve para las dos opciones de D-2, que sigue pendiente: un cliente (un valor) o dos (dos valores).

**Compatibilidad:** compatible para Keycloak. `NewVerifier` conserva su firma y un solo valor sin comas se comporta igual que antes. Al subir el pin, sin tocar código, cambian tres cosas para todos los consumidores: (1) un token que trae `token_use` con un valor distinto de `access` (el ID token de Cognito) se rechaza siempre; Keycloak no emite `token_use`, así que sus tokens no cambian. (2) `JWT_AUDIENCE` se parte por comas y se le quitan los espacios; ninguna configuración actual tiene comas. (3) Una lista con elementos vacíos ya no deja pasar `aud: ["", x]`: antes, con `JWT_AUDIENCE` vacía, `bff`, `realtime` y `mensajeria` lo aceptaban. El respaldo a `client_id` cuando el token no trae `aud` solo existe con `ConTokenUseAccess`, así que con la configuración de Keycloak un token sin `aud` se sigue rechazando.

**Cambios:**
- `auth/jwt.go`: `NewVerifier` parte la audiencia por comas (`splitAudiences`); la verificación de audiencia deja `jwt.WithAudience` y pasa a `checkAudience` (`aud` o, sin `aud`, `client_id`); opciones `ConTokenUseAccess` y `ConEmisor` (`jwt.WithIssuer`, vacío no verifica).
- `auth/jwt_test.go`: `TestVerifyToken_AudienciasYTokenUse` con tokens firmados de prueba: acepta el access token de cada cliente permitido (con y sin `aud`); rechaza el ID token, el token sin `token_use`, el de otro cliente, `aud` ajena con `client_id` permitido, el que no trae ni `aud` ni `client_id`, `iss` ajeno o ausente, el vencido y cualquiera con la lista vacía; los tokens de Keycloak siguen pasando con su configuración actual, con `ConEmisor` y dentro de una lista.
- `README.md`: línea de `auth`.

**Endurecimiento tras la revisión semántica** (`.scratch/semantic-review/platform-80.md` del workspace):
- Un token con `token_use` distinto de `access` (el ID token de Cognito) se rechaza siempre, con o sin `ConTokenUseAccess`. Keycloak no emite `token_use`, así que no le afecta.
- El respaldo a `client_id` cuando no hay `aud` solo existe con `ConTokenUseAccess`. Sin la opción, un token sin `aud` se rechaza como antes.
- `ConEmisor("")` rechaza todo token, igual que la lista de audiencias vacía. Antes no revisaba nada y no avisaba.

**Pendiente:** versión nueva y su adopción en `core`, `mensajeria`, `realtime`, `procesamiento` (`tracking`) y `bff`. Con Cognito cada uno debe pasar `ConTokenUseAccess()` y `ConEmisor(JWT_ISSUER)`; `core` y `mensajeria` pueden quitar entonces su `verificadorConEmisor`. Elegir las audiencias espera D-2.

## 2026-12-22 15:45 — server: HTTPS opcional con certificado autofirmado en memoria (DEC-186, DEV-03)

**Resumen:** con `HTTPS_ENABLED=true`, `server` sirve HTTPS con una llave ECDSA P-256 y un certificado autofirmado de un año, generados al arrancar y solo en memoria (nunca a disco ni al log). `MinVersion` es TLS 1.2. Sin la variable todo sigue en HTTP. El ALB termina TLS y vuelve a cifrar hacia la tarea sin validar el certificado de destino, por eso el autofirmado basta.

**Compatibilidad:** compatible. `New` conserva su firma (no devuelve error); un valor inválido de `HTTPS_ENABLED` o un fallo al generar el certificado se reportan en `Start`, antes de escuchar. Ningún consumidor de las ramas `-d` cambia. Los plazos (`WriteTimeout` incluido) no cambian; el SSE de `realtime` se arregla en ese servicio.

**Valores de `HTTPS_ENABLED`:** vacío o ausente (HTTP), `false` (HTTP), `true` (HTTPS), sin distinguir mayúsculas ni espacios. Cualquier otro (`1`, `yes`, `ture`) hace fallar `Start`: no se usa `config.GetEnvBool` porque ante un valor inválido devuelve el valor por defecto y una tarea mal escrita quedaría en HTTP detrás de un balanceador que espera HTTPS.

**Cambios:**
- `server/tls.go` (nuevo): `httpsEnabled` y `nuevoTLSConfig` (CN y SAN `localhost`, `127.0.0.1`, `::1` y `SERVICE_NAME` si está definido; `ExtKeyUsage` de servidor; huella SHA-256).
- `server/server.go`: `New` asigna el `TLSConfig`; `Start` usa `ListenAndServeTLS("", "")` o `ListenAndServe()` y registra `esquema` (`http`/`https`) y la huella. `signal.Notify` se registra antes de escuchar y se libera con `signal.Stop` al salir.
- `server/tls_test.go` (nuevo): `/ready` por HTTPS con validación del SAN, TLS 1.1 rechazado y TLS 1.2 aceptado, `/health` por HTTP sin variable, apagado con SIGTERM en ambos modos, valores de la variable, valor inválido que no escucha, y certificado sin `SERVICE_NAME`.

**Señales:** `signal.Notify` se registra antes de escuchar y se libera con `signal.Stop` al terminar `Start`. Efecto para los servicios sin otro manejador de señales: un segundo SIGTERM durante la limpieza posterior a `Start` (cierre de pools, bus, otel) ahora termina el proceso; antes se ignoraba. Los que usan `signal.NotifyContext` (p. ej. `identidad`) no cambian.

**Health checks:** con `HTTPS_ENABLED=true`, el health check del contenedor de ECS y el del target group deben ir por HTTPS sin validar el certificado (`curl -fsk https://…/ready`); `curl http://` falla. Ver README.

**Prueba de TLS 1.1:** el handshake con TLS 1.1 no protege por sí solo la regla de 1.2 (el cliente de Go ya no ofrece 1.1); la protege la aserción sobre `MinVersion` del `tls.Config`.

**Pendiente:** versión `v0.1.19` y su adopción en `core`, `mensajeria`, `realtime` y `procesamiento` (tag lo crea Kiro tras la promoción).
## 2026-12-21 [docs] — README al día con el estado de `-d`

**Resumen:** El README no mencionaba `bus/nats`, `bus/aws`, `bus/redis`, `bus/driver`, `migrate` ni `cmd/ejemplo`, decía que el adaptador del bus no existía y describía la configuración de forma imprecisa.

**Cambios:**
- Documenta los adaptadores del bus, `BUS_DRIVER` y sus variables, `driver.SinDifusion` y `migrate`.
- Corrige `config.Load` (solo `HTTP_ADDR` y `SERVICE_NAME` tienen valor por defecto), agrega la categoría `prohibido` y el módulo `procesamiento` (deployable `tracking`).
- Sustituye el ejemplo de arranque por el de `cmd/ejemplo/api` y describe el CI real.
- Quita la referencia a ADR 32 como pendiente (reemplazado por ADR 37) y a un `00-indice.md` que no existe.

**Archivos modificados:**
- `README.md`
- `CHANGELOG.md`

## 2026-12-21 16:15 — bus/redis: una caída de Redis ya no tumba el `/ready` de los servicios (E0-T13)

**Resumen:** `Ready` del suscriptor de la difusión hacía `PING` a Redis en cada sondeo. Los reconstructores de **revocación** de `bff`, `operacion` y `mensajeria` delegan en él una vez convergidos (los de alcance, incluido el de `reportes`, se suscriben por la cola durable `Subscriber.Subscribe` y no dependen de Redis), así que con Redis caído `/ready` daba 503 en todas las réplicas y el balanceador las retiraba justo cuando el fallback a identidad (ADR 26 §5) debía atender. Ahora `Ready` falla solo hasta que Redis confirma la primera suscripción y desde entonces reporta sano, aunque Redis se caiga. La degradación la expresa la frescura por latido (15 s sin señal, cada petición consulta a identidad, fail-closed). Además `Ready` ya no toca la red: con un Redis lento (conexión abierta sin respuesta) tardaba hasta el `ReadTimeout` del cliente (5 s medidos en la prueba).

**Compatibilidad:** compatible. Cambia la semántica de `Ready` del suscriptor de `bus/redis`: ya no es "Redis responde ahora" sino "la suscripción se confirmó alguna vez". Un servicio que dependa de eso para retirarse con Redis caído dejaría de hacerlo; no hay ninguno en las ramas `-d` actuales. Por construcción, una réplica sana al arrancar con Redis caído sigue sin estar lista (`core` además aborta en `driver.Abrir`).

**Cambios:**
- `bus/redis/difusion.go`: `Ready` lee un `atomic.Bool` que `servir` activa al confirmarse la suscripción. Mientras no se confirme la primera suscripción, `Ready` incluye en su error la última causa (host y puerto, sin URL ni clave). Un sondeo `PING` cada 5 s dentro de `servir` registra el corte (una vez por racha, con la causa del error, sin URL) y su recuperación, porque go-redis reconecta y se resuscribe solo pero descarta el error. El sondeo solo registra, no afecta a `Ready`.
- `bus/redis/ready_test.go`: `Ready` no consulta a Redis (cliente nil, sin Redis); `Ready` incluye la última causa y ni su error ni el log filtran la clave ni la URL de un cliente creado con usuario y clave (puerto cerrado, sin Redis).
- `bus/redis/difusion_test.go` (tag `redis`): Redis sano y luego cortado con un proxy, `Ready` sigue nil, el corte queda en el log, y al volver Redis el worker entrega; Redis que acepta y no responde no bloquea `Ready`. Con el `Ready` anterior (`PING`) las tres pruebas fallan.

**Hallazgo de la revisión del PR #89 de `pf-svc-mensajeria`.** No toca los servicios: no requiere subir el pin para ser correcto, pero el efecto llega a cada servicio al subirlo. El `Ready` de `bus/nats` (`IsConnected`) conserva el comportamiento anterior.

## 2026-12-18 12:10 — bus/nats: `Conectar` ya no repite la URL con su clave en el error (E0-T13)

**Resumen:** con una `NATS_URL` mal formada (espacio, `%zz`, puerto no numérico), el error de `nats.Connect` traía la URL completa, con usuario y clave, dentro del mensaje de `url.Parse`, y los servicios lo escriben en el log de arranque. El arreglo anterior de v0.1.15 solo quitó la URL que el propio `Conectar` agregaba. Ahora, de un `*url.Error` se usa solo la causa (`url.Parse` cita la URL con `%q`, así que una clave con comillas, barras, caracteres de control, bytes UTF-8 inválidos o caracteres invisibles ya no coincide con el texto crudo y un simple reemplazo no la quitaba), y como segunda red se reemplaza por `<url>` cada URL de la lista (separadas por coma) que aparezca en el texto.

**Compatibilidad:** compatible. El error de `Conectar` conserva su texto salvo la URL, pero ya no envuelve el error original (`errors.Is` y `errors.As` contra los errores de `nats.go` dejan de funcionar; ningún servicio lo usa).

**Cambios:**
- `bus/nats/broadcast.go`: `sinURL` y su uso en `Conectar`.
- `bus/nats/conectar_test.go`: URL mal formadas, una lista y un broker caído, y claves con comillas, barra, carácter de control, invisible y UTF-8 inválido; ninguna parte de la URL debe aparecer en el error. Devolver `err.Error()` sin filtrar hace fallar ocho casos, y la versión que solo reemplazaba texto (la primera de este PR) falla los cinco de las claves con caracteres escapados.

**Hallazgo de la revisión del PR #69 de `pf-svc-procesamiento`** (`.scratch/semantic-review/procesamiento-69.md`). `core`, `mensajeria`, `realtime` y `tracking` heredan el arreglo al subir el pin.


## 2026-12-18 10:20 — bus/driver: `SinDifusion` para el servicio que no difunde (E0-T13)

**Resumen:** `driver.Abrir` acepta una opción, `SinDifusion()`, para el servicio que solo usa el bus durable (publicar su outbox y consumir) y nunca difunde a las réplicas, como `tracking`. Con ella, `Puertos.Broadcaster` queda en `nil` con cualquier driver y con `aws` no se pide ni se abre Redis: `REDIS_URL` deja de ser obligatoria. Sin la opción, nada cambia.

**Compatibilidad:** compatible hacia atrás (parámetro variádico nuevo). `leerAWS` (no exportada) recibe si exige Redis.

**Cambios:**
- `bus/driver/driver.go`: tipo `Opcion` y `SinDifusion()`; `Abrir(ctx, reg, getenv, opts ...Opcion)`.
- `bus/driver/driver_test.go`: sin difusión no pide `REDIS_URL` (con difusión sí) y deja el `Broadcaster` en nil.
- `bus/driver/driver_integration_test.go`: la infraestructura de moto pasa a un auxiliar; prueba nueva: `aws` sin Redis publica por SNS y recibe por SQS.


## 2026-12-17 17:10 — bus: `bus/driver` elige el adaptador del bus al arrancar (E0-T13)

**Resumen:** nuevo paquete `bus/driver` con `Abrir(ctx, registry, getenv)`. Lee `BUS_DRIVER` y devuelve los tres puertos del bus (`Publisher`, `Subscriber`, `Broadcaster`) y un cierre. Lo usarán `core`, `mensajeria` y `realtime` (paso 5 de E0-T13) en lugar de repetir cada uno la lectura de variables y la construcción de los clientes de AWS.

**Compatibilidad:** compatible hacia atrás (paquete nuevo). Sin `BUS_DRIVER` se comporta como hoy: NATS, y exige `NATS_URL`. Importar `bus/driver` compila todos los adaptadores; un servicio que use solo uno puede construirlo directo con `bus/nats`, `bus/aws` o `bus/redis`. `go.mod` no cambia.

**Variables de entorno:**
- `BUS_DRIVER`: `nats` (default), `aws` o `memory` (solo desarrollo y pruebas; no cruza procesos).
- `NATS_URL` con `nats`.
- Con `aws`: `BUS_AWS_TEMA_AMPLIA` y `BUS_AWS_TEMA_RESTRINGIDA` (ARN de los temas SNS FIFO), `BUS_AWS_COLAS` (JSON `{"<consumidor>": {"url": "...", "dlq_url": "..."}}`, hasta 64 KiB) y `REDIS_URL` (la difusión). Credenciales y región, por la cadena estándar de AWS (rol de la tarea, `AWS_REGION`).

**Comportamiento:** falla al arrancar si NATS no responde (como hoy), si Redis no responde al PING con `aws`, o si falta configuración, y en ese caso lista de una vez todo lo que falta, en orden alfabético. Con `aws` **no** valida los ARN, que las colas existan ni las credenciales: eso aparece en la primera publicación o recepción (`Ready` del consumidor refleja un fallo de SQS; un tema inexistente solo se ve al publicar). Validarlo al arrancar pide permisos de lectura que el rol mínimo de `bus/aws` no tiene; queda como decisión abierta. Un consumidor que el servicio usa y falta en `BUS_AWS_COLAS` falla al construir el módulo (`Subscribe`), uno a la vez; los nombres de más no generan aviso.

**Mensajes de error sin credenciales:** `REDIS_URL` mal formada ya no repite la URL en el error, y `busnats.Conectar` ya no incluye la URL de NATS (podían traer usuario y clave y acaban en logs). El texto del error de `Conectar` cambia: ya no lleva la URL.

**Al adoptarlo:** `mensajeria` y `realtime` usan hoy `bus/memory` sin variables; con `Abrir`, sin `BUS_DRIVER` pasarían a NATS y exigirían `NATS_URL`. Su despliegue actual debe fijar `BUS_DRIVER=memory` hasta que corran sobre AWS. `memory` deja un aviso (`WARN`) en el log: en producción el outbox marcaría como publicado lo que nunca sale del proceso. `core` debe dejar de exigir `NATS_URL` siempre.

**Cambios:**
- `bus/driver/driver.go`, con `Abrir` y `Puertos`.
- `bus/driver/driver_test.go`: errores de configuración (driver desconocido, default NATS, faltantes, JSON de colas inválido, cola sin DLQ, sin colas, tope de tamaño) y el driver `memory`.
- `bus/driver/driver_integration_test.go` (etiquetas `aws` y `redis`): `Abrir` con `aws` de punta a punta contra moto y Redis (publicar por SNS y recibir por SQS, difundir por Redis, el cierre cierra Redis) y falla al arrancar con Redis caído.
- `bus/driver/driver_nats_test.go` (etiqueta `nats`): el camino por defecto contra NATS real (los tres puertos entregan, el cierre cierra la conexión) y que un broker caído no filtre la URL.
- `bus/nats/broadcast.go`: el error de `Conectar` ya no incluye la URL.

## 2026-12-16 15:30 — bus: adaptador de SNS FIFO + SQS FIFO (`bus/aws`) (E0-T13)

**Resumen:** nuevo adaptador `bus/aws` de `bus.Publisher` y `bus.Subscriber` sobre SNS FIFO y SQS FIFO (ADR 37 §5, ADR 29), la contraparte en AWS de `bus/nats`. Con `bus/redis` (difusión) completa lo que E0-T13 pide para correr el bus en AWS. No lo usa ningún servicio todavía: el cableado en `core`, `mensajeria` y `realtime` es el paso siguiente.

**Compatibilidad:** compatible hacia atrás (paquete nuevo). `go.mod` suma `aws-sdk-go-v2` (`sns`, `sqs`, y `config` y `credentials` solo para las pruebas con etiqueta `aws`). Un servicio compila únicamente lo que importa.

**Cambios:**
- `bus/aws/aws.go`: `Nuevo(sns, sqs, registry, Config)`, `Publish`, `Subscribe`, `Cuarentena`. `Config` recibe los ARN de los dos temas, la cola y la DLQ de cada consumidor, `MaxIntentos` (5), `Visibilidad` (30 s), `EsperaLarga` (20 s), `MaxSobreBytes` (256 KiB) y un `slog.Logger`. El adaptador no crea temas ni colas: los crea la infraestructura como código.
- `bus/aws/consumidor.go`: el consumidor durable. Recibe UN mensaje por llamada (con lotes, los que esperan su turno suman recepciones sin entregarse, inflan el contador de intentos y pueden reaparecer mientras otra réplica procesa el mismo grupo) y corre el handler con un plazo del 80 % de la visibilidad. Acusa (`DeleteMessage`) solo tras el commit del handler, con un contexto propio para que acuse aun durante el apagado. Si el handler falla porque se está apagando, no cuenta como intento ni va a la DLQ. Al fallar la entrega número `MaxIntentos` (cuenta con `ApproximateReceiveCount`), envía el mensaje a la DLQ y después lo borra; si el envío funcionó y el borrado falló, al reaparecer solo reintenta el borrado y no vuelve a correr el handler (mientras el proceso siga vivo: la marca vive en memoria; tras un reinicio el handler idempotente vuelve a correr y la DLQ puede recibir un duplicado pasados 5 min, que el redrive tolera). Un cuerpo ilegible, un tipo o versión no registrado o una superficie distinta van a la DLQ sin llamar al handler.
- `Run` no termina si SQS falla: reintenta cada 1 s y `Ready` refleja el fallo (mismo criterio que `bus/redis`).
- `Publish`: tema por superficie, `MessageGroupId` = `Registry.OrderingKey`, `MessageDeduplicationId` = `EventoID`, atributos `tipo` y `version` para la política de filtro de SNS. Un sobre que no se puede publicar nunca (tipo o versión no registrado, sensibilidad desconocida, `EventoID` o clave de orden que SNS FIFO rechaza —vacíos, de más de 128 caracteres, con espacios o fuera de ASCII imprimible—, o mayor que `MaxSobreBytes` contando también los atributos del mensaje) va a la cuarentena del productor, deja un log de error con metadatos (nunca el payload) y devuelve `nil`. Devolver error haría que `outbox.Relay` lo reintente para siempre y bloquee la outbox del módulo, porque su barrido se detiene en el primer error. Es una pérdida visible solo por el log y `Cuarentena()` (D6 del plan de E0-T13).
- Los logs nunca llevan payload ni el texto de un error del módulo (solo su tipo). `ReceiveMessage` registra un error al cambiar de estado y un aviso al recuperarse. La cuarentena en memoria tiene tope de 1,000 por módulo.
- `bus/aws/aws_test.go`: pruebas sin red con dobles de SNS y SQS. `bus/aws/aws_integration_test.go` (etiqueta `aws`): `bustest.Ejecutar` completo, cinco intentos y DLQ real, filtro por tipo en SNS, venenoso del lado del consumidor y un mensaje sano detrás de uno que falla, contra moto.
- `.github/pull_request_template.md`: la invariante «ningún SDK de AWS (DEC-062)» queda obsoleta por ADR 37; ahora dice que los adaptadores y el SDK viven solo en subpaquetes de `bus`.

**Lo que la infraestructura debe entregar (E0-T12 y E0-T18):**
- Dos temas SNS FIFO (amplio y restringido) y, por consumidor, una cola SQS FIFO con su DLQ FIFO suscrita con **entrega de mensaje crudo** (`RawMessageDelivery`) y política de filtro por el atributo `tipo`. Sin entrega cruda el cuerpo no es un Sobre y todo va a cuarentena.
- Cada DLQ FIFO con el mismo cifrado (KMS) y la misma política de acceso que su cola (ADR 29 §4): el consumidor manda a la DLQ de su superficie también los sobres que llegan con la superficie equivocada.
- Política de la cola que permita a SNS escribir en ella. Redrive de la cola con `maxReceiveCount` mayor o igual a `MaxIntentos` como red de seguridad.
- Permisos por servicio: `sns:Publish` en los dos temas; `sqs:ReceiveMessage`, `sqs:DeleteMessage` y `sqs:SendMessage` (solo a su DLQ) en su cola; nada de crear ni listar.
- Si algún sobre puede pasar de 256 KiB, subir `MaximumMessageSize` del tema (hasta 1 MiB) y `Config.MaxSobreBytes` a la vez.

**Límites conocidos:**
- Probado contra moto (Apache 2.0), no contra SNS y SQS reales: la definición de terminado de E0-T13 exige repetirlo en `argos-dev` (E0-T11 y E0-T12). Un emulador no aplica políticas de acceso ni cifrado. Se descartó LocalStack: exige suscripción para uso comercial desde 2026-03-23 y su versión 3.8 invierte mensajes de un mismo grupo en el fan-out de SNS FIFO (3 de 12 corridas del contrato de orden).
- `BUS_AWS_REAL=1` usa la cadena de credenciales y la región de AWS del entorno (`AWS_REGION`, `mx-central-1` por defecto), sin endpoint fijo, y las pruebas borran los temas y colas que crean. Falta confirmar en `argos-dev` qué credenciales y permisos de creación usará ese usuario de pruebas.
- `TestDosReplicasNoCorrenElMismoGrupoALaVez` solo corre con `BUS_AWS_REAL=1`: moto no aplica la exclusión por grupo de SQS FIFO cuando los consumidores ya esperan en long polling (con el SDK crudo, sin el adaptador, ejecutó 2 del mismo grupo a la vez en 5 de 5 corridas).
- Un productor con clave de orden de texto libre quedaría descartado si tiene espacios o acentos. Revisé `pf-svc-catalogos` (`parametros/umbral.go:147` usa el nombre del parámetro): sus dos valores hoy, `frescura_posicion` y `alerta_sin_senal`, son válidos. Falta la misma revisión en los demás productores antes de conectarlos.
- Un solo ciclo de recepción por consumidor (los mensajes de un lote se entregan uno tras otro). Marcado con `shortcut:` en el código.
- Las pruebas con etiqueta `aws` no corren en CI, igual que las de `nats` y `redis`.
- El cuerpo es el JSON del Sobre con el `Payload` en base64: un tope de 256 KiB son unos 190 KiB de payload.

## 2026-12-16 13:30 — auth: caché de tokens verificados y un solo parseo (DEC-179 #2)

**Resumen:** verificar la firma RS256 del JWT es el costo fijo más grande de una petición a `core`: 39 % del CPU de una petición sin trabajo de negocio, medido con pprof en la prueba de carga del panel. Además, `VerifyToken` parseaba cada token dos veces. Ahora el `Verifier` recuerda los tokens que ya pasaron la verificación hasta su `exp`, y verifica con un solo parseo.

**Qué no cambia (seguridad):**
- **Rotación y fallo cerrado.** Una entrada solo se usa si la **misma clave pública** con que se verificó sigue en el JWKS bajo su `kid`, y si la caché de claves es usable (vigente o dentro de la gracia de 30 s). Rotar una clave, retirarla o reemplazarla conservando el `kid`, y el **fallo cerrado** con el JWKS caído, valen igual que sin caché.
- **Vencimiento.** Un token **vencido** se vuelve a verificar y se rechaza.
- **Revocación.** La revocación de sesiones (ADR 26) no se cachea: el `Middleware` la consulta en cada petición, después de `VerifyToken`.
- **Rechazos.** Los tokens **rechazados no se guardan**: un token alterado o con firma ajena se verifica cada vez.
- **Datos guardados.** La llave es el SHA-256 del token completo y el token no se guarda. Cada llamador recibe su propia **copia profunda** de `Claims` (`Raw` incluido, con listas y mapas anidados).

**Compatibilidad:**
- Las firmas públicas no cambian.
- La caché va activa por omisión con 10 000 entradas (`MaxTokensVerificadosPorOmision`). `ConCacheVerificacion(0)` la apaga y `ConCacheVerificacion(n)` cambia el tope.
- Al llenarse, borra las entradas vencidas recorriendo el mapa bajo el mutex y, si sigue llena, se vacía. En el peor caso eso vuelve al costo sin caché, no rompe nada.
- **Cambian los mensajes de error**, que ahora llegan envueltos en «auth: verificar token: …»: `kid` faltante o desconocido, token malformado (antes «auth: parsear token: …») y JWKS caído. `errors.Is` sigue funcionando y ningún llamador compara mensajes.

**Cambios:**
- `auth/jwt.go`: `VerifyToken` consulta la caché y, si no hay una entrada usable, `verificar` hace un solo `jwt.Parse`, con el `kid` leído en la función de clave. `claveUsable` compara la clave pública y aplica la misma gracia que `getKeys`.
- `auth/verificados.go` (nuevo): `cacheVerificados` (mapa acotado bajo mutex) y `Claims.clonar` (copia profunda).
- `auth/verificados_test.go` (nuevo): cubre estos casos.
  - Reuso desde la caché (contador de aciertos) con copias independientes, también de valores anidados.
  - Token con firma ajena no aceptado ni guardado.
  - Vencimiento por `exp`.
  - Clave retirada del JWKS y clave reemplazada con el mismo `kid`.
  - Fallo cerrado con el JWKS caído.
  - Revocación posterior a cachear el token.
  - Caché apagada, tope y concurrencia (`-race`, cada token con su sesión).
  
  Cada propiedad tiene una mutación que la prueba atrapa. `BenchmarkVerifyToken` compara con y sin caché.
- `auth/jwt_test.go`: `TestVerifyToken_GraciaConJWKSCaido` usa un segundo token, para seguir probando la gracia de `getKeys` y no la caché.
- `README.md`: descripción de `auth`.

**Medido:**
- `BenchmarkVerifyToken` en el host (Apple Silicon): 31 µs y 61 asignaciones por verificación sin caché, contra 1.2 µs y 6 asignaciones con caché.
- En el contenedor de `core` de la prueba de carga (1 vCPU), la verificación costaba ~280 µs por petición (pprof).

**Revisión de seguridad:** Daniel, antes de fusionar (DEC-179 #2). Una revisión previa de `semantic_reviewer` dio NEEDS_CHANGES; esta versión atiende sus siete puntos.

## 2026-12-16 12:50 — bus: difusión sobre Redis (`bus/redis`) y emisor de latido en `bus` (E0-T13)

**Resumen:** nuevo adaptador `bus/redis` del puerto `bus.Broadcaster` sobre Redis pub/sub (ElastiCache/Valkey en AWS, ADR 37 §5), con el mismo contrato que `bus/nats/broadcast.go`: fan-out efímero a todas las réplicas, canal `ai27.broadcast.<tipo>`. Como el emisor de latido tampoco dependía de NATS (solo de `bus.Broadcaster`), se mueve de `bus/nats` a `bus` junto con `TipoHeartbeat` e `IntervaloHeartbeatPorDefecto`, igual que se hizo con el reemisor.

**Compatibilidad:** incompatible para quien use `nats.NuevoEmisorHeartbeat`, `nats.TipoHeartbeat` o `nats.IntervaloHeartbeatPorDefecto`. El único llamador es `pf-svc-core` (`cmd/core/main.go:221`): al subir su pin cambia `busnats.NuevoEmisorHeartbeat(...)` por `bus.NuevoEmisorHeartbeat(...)` con los mismos argumentos. Sin alias en `bus/nats`. `go.mod` no cambia (`go-redis` ya era dependencia directa).

**Cambios:**
- `bus/redis/difusion.go`: `Nueva(goredis.UniversalClient)`, `Broadcast` (PUBLISH) y `SubscribeBroadcast` (PSUBSCRIBE `ai27.broadcast.*`, espera la confirmación de la suscripción antes de leer, se desuscribe al cancelar). `Ready` hace PING. El cliente lo abre y cierra quien lo creó.
- `bus/redis/difusion_test.go` (etiqueta `redis`, contra Redis real): `bustest.EjecutarBroadcaster`; el sobre llega con todos sus campos, incluido `TraceContext`; al cancelar no queda la suscripción colgada (`PUBSUB NUMPAT` vuelve a 0); el latido llega por Redis.
- `bus/heartbeat.go`: movido desde `bus/nats/heartbeat.go` sin cambio de comportamiento.
- `bus/heartbeat_test.go`: pruebas sin broker con `bus/memory` (latidos con tipo y sensibilidad correctos; `Run` devuelve nil al cancelar). Reemplaza a `bus/nats/heartbeat_test.go`.

**Ajustes por la revisión semántica (PR #58):**
- `Run` ya no termina si Redis no responde al arrancar o la suscripción se cae: reintenta cada 1 s y devuelve siempre `nil` al cancelar. Antes devolvía error y el `RunGroup` habría apagado a los demás workers; `bus/nats` no falla en ese caso. `Ready` sigue reportando el fallo.
- El envío al handler espera como máximo 1 s a que haya lugar en el buffer y luego descarta; por defecto go-redis bloquea su lector hasta 60 s. El comentario del código ya dice lo que hace.
- Pruebas nuevas (etiqueta `redis`): un mensaje ilegible y un handler que falla no detienen el consumo; arranque con Redis caído y recuperación al aparecer (con un proxy TCP). En `bus`: un fallo de `Broadcast` no detiene el emisor de latido y se fijan `TipoHeartbeat`, el intervalo por defecto y el nombre del worker.

**Límites conocidos:** lo publicado durante un corte de Redis se pierde (por diseño, ADR 26: la frescura la dan los latidos y la convergencia el snapshot). Si el handler se queda atrás y se llena el buffer de 128, se descartan mensajes tras 1 s. Con ElastiCache en modo clúster el PUBLISH clásico se propaga a todos los nodos; no se probó contra ElastiCache.

## 2026-12-16 09:35 — bus: `NuevoReemisor` pasa a `bus` y recibe la interfaz `Subscriber` (E0-T13)

**Resumen:** el reemisor de difusión (consumidor durable que reemite por el `Broadcaster`) no usa nada propio de NATS: solo llama a `Subscribe`. Se mueve de `bus/nats` a `bus` y acepta cualquier `bus.Subscriber`, de modo que sirva igual con NATS, con el adaptador de AWS de E0-T13 y con el bus en memoria.

**Compatibilidad:** incompatible para quien llame `nats.NuevoReemisor`. El único llamador es `pf-svc-core` (`cmd/core/main.go`): al subir su pin cambia `busnats.NuevoReemisor(bc.durable, ...)` por `bus.NuevoReemisor(bc.durable, ...)`; los argumentos no cambian. No se deja alias en `bus/nats` (se migra al llamador y se borra la API vieja).

**Cambios:**
- `bus/reemisor.go`: `NuevoReemisor(durable Subscriber, difusor Broadcaster, ...)`, movido desde `bus/nats/reemisor.go` sin cambio de comportamiento.
- `bus/reemisor_test.go`: prueba sin broker con `bus/memory`: lo publicado sale por la difusión con todos sus campos intactos (incluidos `Version`, `Sensibilidad`, `OcurridoEn` y `TraceContext`) y un tipo fuera del filtro no se difunde.
- `bus/nats/reemisor_test.go`: usa `bus.NuevoReemisor`; sigue corriendo contra NATS real con la etiqueta `nats`.

## 2026-12-04 10:55 — migrate: un módulo se aplica en una transacción bajo advisory lock (DT-37)

**Resumen:** `migrate.Aplicar` ya no ejecuta cada `.sql` en su propia transacción. Abre una transacción por módulo, toma `pg_advisory_xact_lock` y aplica en ella todos los archivos de todos los esquemas (las dos fases de ADR 33 no cambian). Si un archivo falla, el módulo entero hace rollback. Con eso, el `REVOKE ALL ON ALL TABLES` de cada `0002_grants.sql` ya no se ve ni se persiste sin los grants de los archivos posteriores, y dos corridas simultáneas se serializan en vez de fallar con `tuple concurrently updated`.

**Compatibilidad:** las firmas públicas (`Aplicar`, `Modulo`, `Esquema`, `Ejecutor`, `ResolverEjecutor`) no cambian; los servicios solo suben el pin. Cambia el contrato de comportamiento: el `Ejecutor` debe poder iniciar una transacción (`Begin`, como `*pgx.Conn` y `*pgxpool.Pool`) y el resolver debe devolver el mismo ejecutor para todos los esquemas del módulo; si no, `Aplicar` falla antes de tocar la base. Los tres consumidores (`core`, `mensajeria`, `procesamiento`) devuelven una sola conexión. El lock de `cmd/migrate` de procesamiento (748230) pasa a sobrar. Los `.sql` no pueden llevar `CREATE INDEX CONCURRENTLY`, `VACUUM` ni su propio `BEGIN/COMMIT`; ninguno de los 84 archivos de `repos/*/migrations` lo hace.

**Cambios:**
- `migrate/migrate.go`: transacción única, `pg_advisory_xact_lock` (clave `0x4149323744543337`), rechazo de ejecutores distintos o sin `Begin`, rollback con contexto no cancelable.
- `migrate/migrate_test.go`: el espía implementa `Begin`; pruebas de ciclo begin/lock/commit, rollback, ejecutores distintos y ejecutor sin `Begin`.
- `migrate/migrate_transaccion_integration_test.go`: contra Postgres, estado intermedio observado desde otra conexión, rollback total y 8 corridas concurrentes en 6 rondas (se saltan sin `PLATFORM_GO_TEST_DB`).
- `migrate/migrate_integration_test.go`: usa la conexión directamente en lugar del adaptador `connEjecutor`, que ocultaba `Begin`.

**Ajustes por revisión (PR #53):**
- `lock_timeout` fijo de 10 s (`SET LOCAL`, justo tras el advisory lock, no configurable): si un lock de tabla no se obtiene a tiempo, el módulo revierte completo y reintentar es seguro. La transacción retiene los locks de tabla hasta el COMMIT, así que conviene migrar en ventana de poco tráfico.
- El error de "ejecutores distintos" sugiere resolver todos los roles a un mismo ejecutor (una conexión admin). `mismoEjecutor` ya no entra en pánico con ejecutores cuyo `==` no es válido (se tratan como distintos).
- Pruebas: el resolver recibe el `Rol` de cada esquema; contención de lock con rollback total; ejecutor no comparable.
- **Límite conocido:** el `ALTER ROLE ... SET search_path` que hacen core y mensajeria fuera de `Aplicar` NO queda bajo el lock; dos corridas simultáneas pueden chocar con `tuple concurrently updated`. Lo resolverán los consumidores al subir el pin.

**Archivos modificados:**
- `migrate/migrate.go`
- `migrate/migrate_test.go`
- `migrate/migrate_integration_test.go`
- `migrate/migrate_transaccion_integration_test.go`
- `CHANGELOG.md`

## 2026-12-03 11:51 — arch-test: arista síncrona `bff` → `procesamiento` (DEC-159, corte C)

**Resumen:** `reglas.yaml` permite que `bff` importe el cliente generado de `procesamiento`. El bff lee posiciones por HTTP porque tracking es un desplegable aparte. `procesamiento` sigue sin consumir clientes y `requires_exactly` no cambia (core no compone procesamiento). El grafo sigue acíclico.

**Corrección por hallazgo de revisión:** `go list -deps` hace que core vea los clientes que llegan por bff, así que en cuanto bff importe el de `procesamiento` el arch-test de core habría fallado. `verificarCore` ahora acepta el cliente de un módulo de `requires_exactly` o de una arista declarada (`allowed_edges`) de alguno de ellos; cualquier otro sigue fallando. Cada módulo ya verifica en su repo que solo importa sus aristas.

**Cambios:**
- `tools/arch-test/reglas.yaml`: agrega `procesamiento` a `allowed_edges.bff` con comentario; ajusta los comentarios de cabecera y de `procesamiento: []`.
- `tools/arch-test/verificar.go`: `verificarCore` acepta clientes de aristas de los módulos compuestos; comentario actualizado.
- `tools/arch-test/reglas.yaml`: el comentario de `composition_root` describe la regla real (la clave `requires_exactly` no cambia).
- `tools/arch-test/verificar_test.go`: `TestBffPuedeLeerProcesamiento` fija la arista permitida y que `procesamiento` no tiene aristas; dos pruebas de core (hereda procesamiento por bff; rechaza `realtime`).

**Archivos modificados:**
- `tools/arch-test/reglas.yaml`
- `tools/arch-test/verificar.go`
- `tools/arch-test/verificar_test.go`
- `CHANGELOG.md`

## 2026-12-01 17:21 — arch-test: registrar `procesamiento` en capa dominio sin aristas (DEC-159)

**Resumen:** `reglas.yaml` reconoce el módulo `github.com/AI27-Tech/pf-svc-procesamiento`, creado por DEC-159 como desplegable de tracking. Queda en `layers.dominio` y con `allowed_edges` vacío: sus aristas se declaran cuando consuma clientes generados. No se tocan `composition_root` ni `restricted_edges`.

**Cambios:**
- `tools/arch-test/reglas.yaml`: agrega `procesamiento` a `layers.dominio` y `procesamiento: []` a `allowed_edges`; actualiza el comentario de cabecera para que no afirme que el servicio aún no aparece.

**Archivos modificados:**
- `tools/arch-test/reglas.yaml`
- `CHANGELOG.md`

## 2026-11-18 13:07 — arch-test: `listarAlcances` en la arista restringida a `identidad` (DEC-149 #20, #22)

**Resumen:** `reglas.yaml` documenta que `operacion`, `reportes` y `mensajeria` también leen de `identidad` el snapshot de alcance (`listarAlcances`) para reconstruir su proyección de `alcance.cambiado`. Solo cambia la regla escrita: la arista se verifica por paquete y ya estaba permitida, así que ningún consumidor cambia de resultado.

## 2026-11-03 15:39 — auth: un token sin rol ni claim `audiencia` se rechaza (fallo cerrado, DEC-129)

**Resumen:** `VerifyToken` ya no deriva Audiencia Interno de un token sin rol. Si el token no trae el claim personalizado `audiencia` y su `rol` falta, está vacío o no es cadena, la verificación falla y el middleware responde 401 `no_autorizado`, igual que a un token inválido.

**Contexto:** `audienciaDesdeRol` mapeaba todo lo que no fuera `cliente` a Interno, incluido el rol vacío. Con DEC-129 la audiencia Interno no se acota por tenant, así que ese token habría leído datos de todos los clientes. Lo reportó el PR #22 de `pf-svc-reportes`.

**Sin cambio:** con claim `audiencia` explícito se usa tal cual; `cliente` → Cliente; los siete roles internos → Interno. Un rol no vacío desconocido sigue dando Interno: este paquete no conoce la lista de roles de DEC-053 (pendiente de decisión).

**Cambios:**
- `auth/jwt.go`: `VerifyToken` rechaza el token sin claim `audiencia` y sin rol antes de derivar la Audiencia.
- `auth/jwt_test.go`: prueba de rechazo (rol ausente, vacío, no cadena, y `audiencia` vacía) con 401 `no_autorizado` por el middleware; tabla de los siete roles internos → Interno por `VerifyToken`; rol desconocido → Interno (comportamiento vigente fijado).

**Verificación:** `gofmt` limpio, `go vet ./...`, `go build ./...`, `go test -race ./...`, `go test ./tools/arch-test/...` y humo de arch-test en verde. La prueba de rechazo falla sin el arreglo.

## 2026-10-30 — errores: categoría Prohibido (403) y código de máquina en Conflicto (Ola C, E8-T14)

**Resumen:** la taxonomía gana una categoría `CategoryProhibido` (mapea a 403, `String()` = `"prohibido"`) para el caso "autenticado pero sin facultad", distinto de `NoAutorizado` (401, sin autenticar). Y `PlatformError` gana un campo opcional `Codigo`: un código de máquina más fino que `Category.String()`, para que un conflicto que el cliente necesita distinguir (p. ej. `cierre_anticipado_solo_por_incidencia`) viaje como código estable sin crear una categoría por cada variante de 409.

**Contexto:** antes solo existía `NoAutorizado` (que aplastaba 403 en 401) y el 409 salía siempre con código genérico `"conflicto"`; el detalle quedaba en el mensaje libre. El `bff` tenía un tipo `Prohibido` local para fabricar el 403 en su borde, y `mensajeria` metía cadenas-código en el mensaje del conflicto. Esta ola da a la plataforma la pieza que ambos imitaban. Resuelve A3/B1 de E8-T14 (DEC-111).

**Aditivo, sin regresión:** `CategoryProhibido` se añade al final del enum (no renumera los iota existentes). El campo `Codigo` es opcional: cuando está vacío, el borde HTTP sigue usando `Category.String()` como hoy. Ningún servicio cambia de comportamiento hasta que adopte los constructores nuevos.

**API nueva:**
- `CategoryProhibido` + `NewProhibido(msg, args...)` → 403 / `"prohibido"`.
- `NewConflictoCodigo(codigo, msg, args...)` → 409 con `Codigo` específico.
- `CodigoDe(err) string`: el código que el borde debe emitir (el `Codigo` del error si lo trae, si no `Category.String()`, y `"desconocido"` para un error ajeno). Centraliza la regla para que cada responder no la repita.

**Verificación:** `gofmt`, `go vet`, `go test ./errors/` en verde. Tests nuevos para 403, `NewConflictoCodigo`, `NewProhibido` y `CodigoDe` (tres ramas).

## 2026:10:19 (hora local) — paquete `migrate`: aplicador de migraciones en dos fases (E0-T7, DEC-096)

**Resumen:** Nuevo paquete `migrate` que aplica las migraciones SQL que cada módulo embebe (`migrations.FS`), respetando el orden entre esquemas y la separación en **dos fases** que la excepción de GRANT de `operacion` obliga (ADR 33): primero el `0001` de cada esquema (estructura: esquema, rol, tablas), luego el resto de cada esquema (grants cruzados y migraciones posteriores). Es la pieza que implementa DEC-096 por el lado de plataforma; no abre conexiones ni elige credenciales.

**Contexto:** los `cmd/` de core y mensajeria tenían un TODO de "aplicar migraciones antes de servir tráfico", pero los `0001` hacen `CREATE SCHEMA`/`CREATE ROLE`, que un rol de app con privilegio mínimo no puede. DEC-096 decidió que esas migraciones de estructura corran como **bootstrap de despliegue** con credencial administrativa, no desde el arranque del servicio (invariante I1). Por eso el aplicador recibe un `ResolverEjecutor` (rol → `Ejecutor`) y nunca abre conexiones: el bootstrap le pasa una conexión administrativa; el servicio nunca porta privilegio de crear schema/rol. Es el mismo trabajo que hoy hace `scripts/gate-g2/entorno.sh` en bash, promovido a un artefacto reutilizable en Go.

**Cambios:**
- `migrate/migrate.go` (nuevo): tipos `Esquema`, `Modulo`, `Ejecutor`, `ResolverEjecutor` y `Aplicar(ctx, Modulo, ResolverEjecutor)`. `Aplicar` valida por adelantado (archivos presentes, ejecutor por rol) y falla antes de tocar la base si algo falta; luego aplica en dos fases. Sin dependencia externa nueva (solo pgx, ya presente).
- `migrate/migrate_test.go` (nuevo): orden de dos fases con un módulo multi-esquema, caso de un solo esquema, validación previa que no aplica nada al fallar, rol sin ejecutor, y propagación de error de `Exec`. Con FS falso (`testing/fstest`) y un ejecutor espía; sin Postgres.
- `migrate/migrate_integration_test.go` (nuevo): aplica contra Postgres real SQL que reproduce el grant CRUZADO (esquema `b/0002` otorga al rol que crea `a/0001`), verifica que el grant quedó y que reaplicar es idempotente. Guardado por `PLATFORM_GO_TEST_DB` (se salta sin DSN).

**Verificado:** `gofmt` limpio, `go vet ./...`, `go build ./...`, `go test ./...` (suite completa del repo en verde). Test de integración en verde contra Postgres 16 local (`PLATFORM_GO_TEST_DB`). `arch-test` del repo en verde.

**Fuera de este cambio (pasos siguientes de E0-T7, en otros repos):** cablear `migrate.Aplicar` como paso de bootstrap de despliegue, retirar los TODO de migraciones de `cmd/core`/`cmd/mensajeria` y de los `cmd/api` standalone, y reusarlo desde el gate. Esos tocan pf-svc-core/pf-svc-mensajeria y consumen una versión publicada de este paquete.

## 2026:10:14 (hora local) — nombre de worker durable consistente entre transportes

**Resumen:** El consumidor durable del bus en memoria ahora nombra su worker con el mismo esquema que el de NATS: `bus-durable:<durableName>`. Antes el bus en memoria devolvía solo `<durableName>`, así que un mismo módulo (p. ej. reportes) aparecía en readiness como `worker:reportes` con el bus en memoria y como `worker:bus-durable:reportes` con NATS. Esa discrepancia rompía la paridad de observabilidad y obligaba a los tests a sortear el nombre.

**Cambios:**
- `bus/memory/memory.go`: `consumidor.Name()` pasa de `c.nombre` a `"bus-durable:" + c.nombre`, igual que `bus/nats/jetstream.go`. Comentario que ata ambos: si cambia en uno, cambia en el otro.
- `bus/bustest/bustest.go`: nuevo caso de contrato `NombreDurableConPrefijo` en la batería compartida (`Ejecutar`), que afirma `Subscribe("mod-a", …).Name() == "bus-durable:mod-a"`. Al vivir en `bustest`, el contrato se verifica en AMBOS transportes (memoria y NATS) con una sola aserción.

**Verificado:** gofmt limpio, `go vet ./...`, `go build ./...`, `go test ./...` (batería de memoria con el caso nuevo en verde). Batería de NATS con el caso nuevo en verde contra un broker local (`go test -tags nats ./bus/nats/`, NATS 2 por docker). CI sin broker sigue en verde (el paquete `bus/nats` no corre sin el tag).

**Archivos modificados:**
- `bus/memory/memory.go`
- `bus/bustest/bustest.go`

## 2026:10:05 (hora local)

**Resumen:** Se corrige la compuerta muerta de acceso a módulos privados en el CI. El paso "Configurar acceso a módulos privados" tenía `if: ${{ env.GH_PAT != '' }}`, que se evalúa ANTES de aplicar el `env` del propio paso, así que `env.GH_PAT` siempre estaba vacío y el paso se saltaba siempre. En platform-go era inofensivo (no tiene dependencias privadas), pero era configuración muerta y engañosa, inconsistente con los repos `pf-svc-*`.

**Cambios:**
- `.github/workflows/ci.yml`: `GH_PAT` y `GOPRIVATE` suben a nivel de job en `build-test`; el paso de configuración de git deja de tener el `if` muerto y corre incondicionalmente (si `GH_PAT` está vacío, el `insteadOf` no estorba a los módulos públicos). Mismo patrón ya aplicado en core/catalogos/etc.

**Verificado:** YAML válido. No cambia el comportamiento observable del CI de platform-go (no tiene dependencias privadas), pero elimina la trampa para cuando las adquiera.

**Archivos modificados:**
- `.github/workflows/ci.yml`

## 2026:10:06 12:55

**Resumen:** Se reemplazó la plantilla de Pull Request (venía copiada del frontend) por una adaptada a esta librería compartida.

**Cambios:**
- Se reescribió `.github/pull_request_template.md`: la anterior era la del portal-cliente (comandos pnpm, invariantes de UI), que no aplica. La nueva es específica de `pf-pkg-platform-go`: librería sin dominio, puertos agnósticos (bus/worker/inbox), `auth` neutral respecto del proveedor, arch-test, compatibilidad hacia atrás y verificación con `go test -race` y `bus/bustest`.

**Archivos modificados:**
- `.github/pull_request_template.md`

## 2026:10:05 00:00

**Resumen:** Deltas P1–P9 de `01-cimientos-compartidos.md` sobre `pf-pkg-platform-go`: se agregaron las piezas reutilizables de workers y bus de dominio (puerto agnóstico + pruebas de contrato + adaptador en memoria), inbox, outbox.Relay, métricas OTel y helpers de traza, el refactor de `auth` (Audiencia de dominio separada del claim técnico `aud`, Authenticator, middleware común con forma de Error, refresco proactivo del JWKS), la herramienta `arch-test`, la plantilla Docker parametrizada y la CI. El adaptador concreto del broker V1 queda **en espera de ADR 32** (on-premise; propuesta NATS JetStream) y no se construye aquí.

**Cambios:**
- `worker/`: interfaz `Worker` (Name/Run/Ready) y `RunGroup`, que arranca N workers, registra su readiness en `health.Registry` y espera el drenado al apagar; apagado coordinado si uno falla.
- `bus/`: puerto agnóstico del bus de dominio (ADR 29) — `Sobre`, `Publisher`, `Subscriber`, `Handler`, `Registry` (lo inyecta el módulo) y `Broadcaster`. Sin transporte, sin dominio. `bus/bustest`: pruebas de contrato (orden por clave de agregado, venenoso→cuarentena antes del acuse, duplicado→un solo efecto, acuse tras commit, separación amplia/restringida, difusión a todas las réplicas). `bus/memory`: adaptador en memoria que pasa `bustest`; solo desarrollo y pruebas.
- `inbox/`: `InboxDDL` + `Registrar` idempotente por `evento_id` en la tx del efecto; `ErrYaProcesado` distingue duplicado de fallo (ADR 29 §1).
- `outbox/relay.go`: `Relay` (worker) que drena la outbox del módulo y publica por `bus.Publisher`, marcando `publicado` solo tras el acuse; un fallo de transporte deja la fila pendiente (at-least-once) y detiene el barrido para preservar el orden por agregado.
- `observability/`: `InitMeterProvider` y `Init` (trazas + métricas con shutdown combinado); `WorkerMetrics` (procesados, fallidos, en cuarentena, pendientes, antigüedad, duración); helpers `Inject`/`Extract` y `IniciarSpanConsumidor`.
- `auth/`: se separó `Audience` (claim técnico `aud`) de `Audiencia` (dominio `Cliente`|`Interno`, DEC-054, con derivación desde el rol como respaldo); interfaz `Authenticator`, función `Middleware(Authenticator, RevocationChecker)` con la forma `Error` de la plataforma (I3), `ContextWithClaims` exportado, costura opcional de revocación (ADR 26 §3) y refresco proactivo del JWKS antes del TTL con jitter, conservando la gracia de 30 s como respaldo (DEC-056). El verificador no conoce al proveedor: URL y emisor se inyectan.
- `tools/arch-test/`: `main` + `reglas.yaml` embebido (única copia del grafo, ADR 17/E0-T6) + verificación de las reglas (a)–(e) con `go list -deps`, detección de ciclos y casos negativos en pruebas.
- `templates/Dockerfile`: plantilla parametrizada por `CMD_PATH` (obligatorio, sin default); se quitaron `ROOT`/`MODULE_PATH`; token privado como secreto de BuildKit. Se eliminó el `Dockerfile` de la raíz.
- `.github/workflows/ci.yml`: build, vet, test (`-race`) con servicio Postgres y `PLATFORM_GO_TEST_DB`, pruebas de `arch-test` (incluidos negativos) y build de `templates/Dockerfile` contra `cmd/ejemplo/api`.
- Correcciones de prosa/comentarios a la realidad on-premise (ADR 29/32): se quitaron referencias a Cognito, SNS FIFO y `MessageGroupId` del README, `outbox/publisher.go`, `config/config.go` y el comentario de `cmd/ejemplo/api/main.go`.
- Dependencias: `go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp`, `go.opentelemetry.io/otel/sdk/metric` y `gopkg.in/yaml.v3` como directas.

**Pendiente (reportado, no bloquea este entregable):**
- `bus/<broker>/` (adaptador del broker V1) y la difusión real de `sesion.revocada` esperan a que ADR 32 elija componente (DEC-062). Aquí solo van el puerto y el doble en memoria.
- La proyección compartida de revocación (E0-T4) usa la costura de P8; dónde vive queda para 03 y 09.

**Archivos modificados:**
- `worker/worker.go`, `worker/worker_test.go`
- `bus/bus.go`, `bus/bustest/bustest.go`, `bus/memory/memory.go`, `bus/memory/memory_test.go`
- `inbox/inbox.go`
- `outbox/relay.go`, `outbox/relay_test.go`, `outbox/publisher.go`
- `observability/metrics.go`, `observability/trace.go`
- `auth/jwt.go`, `auth/jwt_test.go`
- `tools/arch-test/main.go`, `tools/arch-test/reglas.go`, `tools/arch-test/reglas.yaml`, `tools/arch-test/verificar.go`, `tools/arch-test/verificar_test.go`
- `templates/Dockerfile` (nuevo), `Dockerfile` (eliminado)
- `.github/workflows/ci.yml`
- `cmd/ejemplo/api/main.go`, `config/config.go`
- `README.md`, `go.mod`, `go.sum`

## 2026:09:17 11:16

**Resumen:** Se terminó `platform-go` a la especificación E0-T1: se alineó la outbox con el sobre de contratos, se completó la propagación de OpenTelemetry hasta el evento, se agregó una plantilla `cmd/` copiable y se cubrió la Definición de Terminado con pruebas (aislamiento por schema, supervivencia de outbox, traza HTTP → outbox) más pruebas del verificador JWT.

**Cambios:**
- Outbox alineada con el `Sobre` de `pf-pkg-contracts`: `Event` ahora lleva `EventoID` (UUID autogenerado si falta), `Tipo`, `Version`, `AgregadoID` (clave de orden, obligatoria), `Sensibilidad` (amplia/restringida, default amplia), `OcurridoEn` (UTC) y `Payload`. Se agregó `outbox.OutboxDDL` con la tabla estándar (`evento_id` único, `trace_context` JSONB, `publicado`, índice parcial de pendientes). Se eliminó `PublishWithMetadata` (el sobre cubre la necesidad).
- Propagación OpenTelemetry completa: `observability.InitTracerProvider` fija el propagador W3C global (`TraceContext`+`Baggage`); el servidor instrumenta el mux con `otelhttp` para iniciar span por petición; el `Publisher` persiste el contexto de traza del `ctx` en la columna `trace_context` y expone `TraceContextFromRow`/`SpanContextFromRow` para el worker.
- Plantilla `cmd/ejemplo/api/main.go`: raíz de composición mínima copiable (config → observabilidad → servidor con `/health` y `/ready` → apagado ordenado).
- Corrección de `config.Load`: las URLs de Postgres/Redis/JWKS/OTel pasan a ser **opcionales** en el `Config` base; cada módulo declara las obligatorias vía `requiredEnvVars`. Antes eran obligatorias siempre, lo que impedía arrancar un módulo mínimo.
- Pruebas: `TestAislamientoPorSchema` (verifica `permission denied for schema`), `TestOutboxSobreviveReinicio`, `TestTraceRoundTrip`/`TestTraceSinSpan` y `TestTrazaHTTPHastaOutbox` (traza HTTP → outbox), y 11 pruebas del verificador JWT (`auth/jwt_test.go`: firma válida/ inválida, expirado, audiencia, `kid`, fail-closed, gracia, middleware, claims). Las de integración se saltan sin `PLATFORM_GO_TEST_DB`.
- Helper de pruebas `internal/dbtest` para las pruebas que requieren Postgres.
- Se corrigió un comentario corrupto en `auth/jwt.go` y se tradujeron comentarios de `auth/helpers.go`. README ampliado (outbox, pruebas de integración) y `/readiness` → `/ready`.
- Dependencias: se agregaron `go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp` y `github.com/google/uuid` como directas; se mantuvo todo OpenTelemetry alineado en v1.46.

**Archivos modificados:**
- `outbox/publisher.go`, `outbox/otel.go`
- `observability/otel.go`
- `server/server.go`
- `config/config.go`, `config/config_test.go`
- `auth/jwt.go`, `auth/helpers.go`, `auth/jwt_test.go`
- `cmd/ejemplo/api/main.go`
- `internal/dbtest/dbtest.go`
- `pgxpool/aislamiento_integration_test.go`
- `outbox/publisher_integration_test.go`, `outbox/trace_test.go`, `outbox/trace_http_integration_test.go`
- `README.md`
- `go.mod`, `go.sum`

## 2026:09:17 12:30

**Resumen:** Corrección de comentarios, docstrings y mensajes de error a español (México) para cumplir con `naming-conventions.md`.

**Cambios:**
- Se tradujeron todos los comentarios y docstrings de código de inglés a español.
- Se tradujeron los mensajes de error de los paquetes a español.
- Se tradujeron los mensajes de error HTTP (auth middleware) a español.
- Se actualizaron los tests unitarios con descripciones en español.
- Se mantuvieron los identificadores de código en inglés (excepto sustantivos de dominio como `Audiencia`, `SesionID`, `Rol`).

**Archivos modificados:**
- `config/config.go`
- `config/config_test.go`
- `errors/errors.go`
- `errors/errors_test.go`
- `health/health.go`
- `health/health_test.go`
- `pgxpool/pool.go`
- `outbox/publisher.go`
- `auth/jwt.go`
- `observability/otel.go`
- `redis/client.go`
- `server/server.go`

## 2026:09:17 12:00

**Resumen:** Creación del entregable cero E0-T1: paquete compartido `packages/platform-go` con los componentes fundamentales para los microservicios de AI27 V1.

**Cambios:**
- Se creó el módulo Go `github.com/AI27-Tech/pf-pkg-platform-go` con Go 1.27.
- Se implementó `config/`: carga de variables de entorno con validación fail-fast y helpers para int, duration, bool.
- Se implementó `errors/`: taxonomía estable de errores (no_autorizado, no_encontrado, validacion, conflicto, degradado, roto, rate_limit) con mapeo a HTTP status.
- Se implementó `health/`: handlers HTTP `/health` (liveness) y `/ready` (readiness) con registry de checks por servicio.
- Se implementó `pgxpool/`: wrapper de pool de Postgres por rol de BD, con health check para readiness (invariante I1).
- Se implementó `outbox/`: publisher transaccional que inserta eventos en la tabla outbox del schema del llamador dentro de la misma transacción.
- Se implementó `auth/`: verificador JWT con JWKS cacheado, TTL, fallo cerrado, extracción de claims (rol, tenant, Audiencia, sesion_id) y middleware HTTP.
- Se implementó `observability/`: inicialización de OpenTelemetry con exportador OTLP HTTP y resource attributes.
- Se implementó `redis/`: cliente Redis compartido con health check para readiness.
- Se implementó `server/`: servidor HTTP con graceful shutdown, signal handling, drenado de conexiones y health routes.
- Se creó `Dockerfile` multi-stage parametrizado por raíz de composición.
- Se creó `README.md` con documentación completa del paquete.
- Se agregaron tests unitarios para config (4 tests), errors (5 tests) y health (6 tests).

**Archivos modificados:**
- `go.mod`
- `config/config.go`
- `config/config_test.go`
- `errors/errors.go`
- `errors/errors_test.go`
- `health/health.go`
- `health/health_test.go`
- `pgxpool/pool.go`
- `outbox/publisher.go`
- `auth/jwt.go`
- `auth/helpers.go`
- `observability/otel.go`
- `redis/client.go`
- `server/server.go`
- `Dockerfile`
- `README.md`
