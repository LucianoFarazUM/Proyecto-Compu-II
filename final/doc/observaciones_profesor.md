# Observaciones del profesor: sincronización, recursos y errores

## Para qué sirve este documento

El profesor pidió revisar riesgos de **sincronización**, **gestión de recursos** y
**manejo de errores**. Este anexo toma cada observación, indica si ya estaba contemplada
en el diseño, explica cómo la resolvemos y deja un criterio de aceptación verificable.

> **Importante:** el código actual está en Fases 1–3 (configuración, CLI, utilidad base
> de apagado, protocolo NDJSON y persistencia Postgres). Las fases 4–10 todavía no están
> implementadas. Por eso, cuando aquí decimos
> “resuelto”, significa **contrato de diseño definido**, no que ya esté corriendo. La
> columna “Fase” indica dónde se implementa y se prueba.

La arquitectura actual usa **Postgres** (no SQLite) y un **worker Celery normal,
escalable** (sin `worker-persistence`, sin cola `persistence` y sin `beat`). Cuando la
observación menciona SQLite, conservamos el principio de fondo —cerrar conexiones y
recuperarse de errores— pero aplicado a Postgres.

## Cómo leer las marcas

| Marca | Significado |
|---|---|
| `[Sí]` | Ya estaba explícito en el diseño actual. |
| `[Parcial]` | Estaba mencionado, pero faltaba precisar el comportamiento o el criterio de prueba. |
| `[Nuevo]` | No estaba contemplado de forma explícita; se agrega ahora al diseño. |

## Resumen de cobertura

| # | Observación | Estado | Decisión principal | Fase |
|---|---|---|---|---|
| A1 | Colas al alcanzar su capacidad máxima | `[Parcial]` | `metrics_q` acotada y droppable; `events_q` acotada con degradación explícita; control con un solo comando en vuelo | 6–7 |
| A2 | Orden consistente entre comandos y confirmaciones | `[Parcial]` | `command_id`, FIFO por agente, un solo comando en vuelo y lock de escritura por socket | 6–7 |
| A3 | Confirmaciones tardías de comandos expirados | `[Nuevo]` | `deadline` por comando; `ack` tardío no cambia estado y queda como `ack_late` | 7 |
| A4 | Dos decisiones simultáneas sobre el mismo agente | `[Parcial]` | gestor único y serial; estado por agente; `decision_in_flight`; dedupe por `(session_id, seq)` | 7 |
| A5 | Cierre sin mensajes pendientes sin procesar | `[Parcial]` | parada de productores, drenaje con deadline, sentinelas y `join()` | 6–7 |
| A6 | Estructuras compartidas del receptor protegidas | `[Parcial]` | registro de sesiones dueño del event loop; `call_soon_threadsafe`; locks solo para contadores | 6 |
| B1 | Cierre de conexiones TCP al desconectarse un agente | `[Parcial]` | `try/finally`, `close()` + `wait_closed()`, baja idempotente del registro | 6 |
| B2 | Terminación de procesos hijos al detener el servidor | `[Nuevo]` | parada cooperativa → `join(timeout)` → `terminate()` → `kill()` | 6–7, 9 |
| B3 | Finalización de hilos `notifier` y `publisher` | `[Parcial]` | `stop_event`, sentinelas, timeouts y `join()` con deadline | 6 |
| B4 | Cierre de conexiones SQLite incluso ante excepciones | `[Parcial]` | ya no hay SQLite: Postgres con `with`/`finally`, rollback y cierre de pool | 3–4 |
| B5 | Apagado de Celery sin estados inconsistentes | `[Parcial]` | `acks_late`, reentrega, idempotencia de métricas/eventos, warm shutdown y límites de tiempo | 4 |
| B6 | SIGINT/SIGTERM sin procesos huérfanos | `[Parcial]` | `ShutdownController`, secuencia única de apagado, `init: true` y `STOPSIGNAL` en Docker | 1, 6, 9 |
| B7 | Cierre ordenado de `multiprocessing.Queue` y mensajes pendientes | `[Nuevo]` | frenar productores → drenar → `close()`/`join_thread()`; `cancel_join_thread()` solo como último recurso | 6–7 |
| C1 | Errores TCP aislados por agente | `[Parcial]` | excepción capturada por tarea de sesión; el accept loop sigue vivo | 6 |
| C2 | Mensaje inválido desconecta solo a un cliente | `[Parcial]` | `error` + cierre de esa sesión; nunca se propaga al servidor completo | 2, 6 |
| C3 | Excepciones de workers registradas | `[Parcial]` | log estructurado, clasificación del error, retry solo para transitorios | 4 |
| C4 | Errores de base de datos informados y recuperables | `[Parcial]` | transacción con rollback, cierre garantizado, retry con backoff para errores transitorios | 3–4 |
| C5 | Fallos de Redis con estrategia de recuperación | `[Parcial]` | timeouts, no bloquear el loop, degradar/dropear, reconexión automática y `/health` degradado | 4, 6 |
| C6 | Errores esperables vs. inesperados | `[Nuevo]` | taxonomía en `errors.py` y política distinta para cada clase | 2–6 |

## A. Sincronización

### A1. ¿Qué pasa cuando las colas alcanzan su capacidad máxima?

**Riesgo.** Si las colas no tienen tope, un pico o una caída de Redis puede agotar la
memoria. Si se bloquea el productor, se congela el event loop y todos los agentes dejan de
ser atendidos.

**Resolución.**

- `metrics_q` es una `queue.Queue(maxsize=...)` **acotada y droppable**. Si está llena, se
  descarta la métrica **entrante** (drop-newest), se incrementa
  `dropped_metrics_total{reason="queue_full"}` y se sigue. Nunca se bloquea el loop.
- `events_q` también es acotada, pero con capacidad mayor y prioridad de drenaje. Si se
  llena, el sistema entra en modo `DEGRADED_BACKPRESSURE`: deja de aceptar conexiones
  nuevas, cierra la sesión que intentó encolar el evento que no entró y registra
  `event_overflow_total`. No se pierde el **heartbeat**, porque ese se atiende inline y no
  pasa por `events_q`.
- El control no usa `events_q`: va por `mp.Queue`. Esa cola también es acotada y tiene un
  solo comando en vuelo por agente, así que no puede crecer sin control.
- La cola de resultados (`ack`/timeout del receptor hacia el gestor) también es acotada.
  Si se llena, se descarta el resultado y el gestor lo resolverá por timeout; el sistema no
  se bloquea esperando una confirmación.

**Por qué está bien así.** Los datos de métricas son muestras periódicas: bajo saturación
es preferible perder una muestra antes que congelar el receptor. El control y la liveness
tienen caminos separados y priorizados. La degradación es visible y medible, no silenciosa.

**Dónde se implementa.** `server/session.py`, `server/publisher.py`, `server/notifier.py`,
`server/stats.py`.

**Prueba de aceptación.** Llenar `metrics_q` y verificar que el productor no se bloquea y
que aumenta el contador de descartes. Llenar `events_q` y verificar que el server entra en
degradación, cierra solo la sesión afectada y sigue atendiendo heartbeats de otros agentes.

### A2. ¿Comandos y confirmaciones mantienen un orden consistente?

**Riesgo.** Si el gestor manda dos comandos al mismo agente y las confirmaciones llegan
mezcladas, se puede aplicar un intervalo viejo o perder la correlación.

**Resolución.**

- Cada comando lleva un `command_id` único y un `deadline`.
- El gestor mantiene **un solo comando en vuelo por agente**:
  `pending_command[agent_id] = {command_id, target_interval, deadline, ...}`.
- Mientras hay un comando pendiente, una nueva decisión para ese agente se registra como
  `deferred` y espera el `ack` o el timeout. No se encadenan comandos sin confirmación.
- El `mp.Queue` del gestor al notifier es FIFO y tiene un único productor y un único
  consumidor. El notifier entrega al socket en ese orden.
- Cada sesión tiene un `asyncio.Lock` para escritura: `heartbeat`, `control`, `error` y
  `ack` no se intercalan a nivel de bytes dentro de una misma línea NDJSON.
- El agente responde `ack` con el mismo `command_id`; el gestor solo aplica el cambio si el
  `command_id` coincide con el pendiente.

**Dónde se implementa.** `control/manager.py`, `control/state.py`, `server/notifier.py`,
`server/session.py`.

**Prueba de aceptación.** Enviar dos decisiones rápidas para el mismo agente: la segunda
debe quedar `deferred`; el orden observado en el socket debe ser comando 1 → ack 1 →
comando 2. Nunca deben verse dos `control` consecutivos sin resolver el primero.

### A3. ¿Pueden llegar confirmaciones tardías de comandos que ya expiraron?

**Riesgo.** Un `ack` viejo puede llegar después del timeout y hacer creer al gestor que el
agente aplicó un cambio que ya no corresponde.

**Resolución.**

- El gestor guarda `deadline = sent_at + command_ack_timeout`.
- Si el `ack` llega antes del deadline y con `command_id` correcto, se aplica el resultado
  (`applied`/`rejected`) y se limpia el pendiente.
- Si el `ack` llega después del deadline, se ignora para la máquina de estados y se
  registra como evento `ack_late`. No se reaplica el comando ni se cambia el intervalo
  asumido.
- Si el `command_id` es desconocido o viejo, también se ignora y se cuenta como
  `stale_ack_total`; no se usa para tomar decisiones.

**Dónde se implementa.** `control/manager.py` y el historial `persist_event`.

**Prueba de aceptación.** Simular un `ack` después del timeout: el estado del agente no
cambia, pero aparece el evento `ack_late` en el historial. Un `ack` con `command_id`
inexistente no altera estado.

### A4. ¿El gestor adaptativo puede procesar dos decisiones simultáneas sobre el mismo agente?

**Riesgo.** Dos eventos de métricas o un override manual podrían disparar dos transiciones
al mismo tiempo y dejar el estado inconsistente.

**Resolución.**

- El gestor corre en **un único proceso** y procesa sus mensajes en un **loop serial**.
  Aunque lleguen dos mensajes juntos, se atienden uno después del otro.
- El estado por agente es de un único dueño: el gestor. Los workers Celery son stateless.
- `decision_in_flight` evita una segunda decisión mientras hay un comando pendiente.
- Las métricas duplicadas por reentrega se deduplican por `(agent_id, session_id, seq)` o
  por el último `seq` visto; un duplicado no genera una nueva decisión.
- Si en el futuro se quisiera escalar el gestor, se debe particionar por `agent_id` y
  garantizar que cada agente tenga un solo escritor. Hoy no hace falta.

**Dónde se implementa.** `control/manager.py` y `control/state.py`.

**Prueba de aceptación.** Inyectar dos `processed_metrics` simultáneos para el mismo agente
y verificar que solo hay una transición/orden de comandos. Inyectar el mismo mensaje dos
veces y verificar que no se repite la decisión.

### A5. ¿El cierre de los procesos evita que queden mensajes pendientes sin procesar?

**Riesgo.** Al recibir SIGTERM, el servidor puede salir antes de que el publisher vacíe las
colas o antes de que el notifier termine de entregar comandos.

**Resolución.** El apagado sigue una secuencia única y con deadline:

1. El handler de señal solo marca `ShutdownController`; no hace trabajo pesado.
2. El servidor deja de aceptar conexiones nuevas.
3. Se deja de producir: no se leen más métricas/eventos de los agentes.
4. El publisher drena primero `events_q` y después `metrics_q`, con un deadline total
   (`shutdown_drain_deadline_s`).
5. Se envía una sentinela al publisher y se hace `join(timeout)`.
6. El notifier recibe su señal de parada y sale de su `get(timeout=...)`; se hace
   `join(timeout)`.
7. Se cierran las sesiones TCP y se baja el registro.
8. Se pide al gestor que se detenga; si no sale, `terminate()` y luego `kill()`.
9. Se cierran las `mp.Queue` y se hace `join_thread()` donde corresponda.
10. Se cierran Redis/Celery y las conexiones de Postgres.
11. Se sale con código limpio.

Si el deadline vence, el sistema **no se cuelga**: registra qué quedó pendiente y fuerza la
salida. Es preferible un cierre observable y acotado antes que un proceso que nunca
termina.

**Dónde se implementa.** `shutdown.py`, `server/main.py`, `server/publisher.py`,
`server/notifier.py`, `control/manager.py`.

**Prueba de aceptación.** Enviar SIGTERM con colas cargadas y verificar que el proceso sale
dentro del deadline, que no quedan hilos/procesos hijos y que se registran los mensajes
descartados por timeout.

### A6. ¿Las estructuras compartidas del receptor están protegidas frente a modificaciones concurrentes?

**Riesgo.** El event loop, el hilo publisher y el hilo notifier podrían tocar el mismo
diccionario de sesiones o los mismos contadores al mismo tiempo.

**Resolución.**

- El registro `agent_id → sesión` es propiedad exclusiva del **event loop**. Solo se
  modifica desde corrutinas.
- El hilo notifier no toca el registro: usa `loop.call_soon_threadsafe(...)` para pedirle
  al loop que entregue un comando.
- El hilo publisher no toca el registro ni los sockets: solo consume colas thread-safe y
  llama a Celery.
- Los contadores compartidos entre hilos (`dropped`, `rate_limited`, profundidad de colas)
  se actualizan con un `threading.Lock` o con estructuras atómicas equivalentes.
- Si llega un `hello` con un `agent_id` que ya existe, el reemplazo se hace dentro del loop:
  se cierra la sesión anterior con motivo `replaced` y se registra la nueva. La sesión
  vieja, en su `finally`, solo se da de baja si sigue siendo la dueña del registro
  (`sessions[agent_id] is self`), para no borrar a la nueva.

**Dónde se implementa.** `server/app.py`, `server/session.py`, `server/notifier.py`,
`server/stats.py`.

**Prueba de aceptación.** Conectar dos veces el mismo `agent_id` y verificar que la sesión
vieja se cierra sin eliminar la nueva. Ejecutar publisher/notifier durante una prueba de
carga y verificar que no hay `RuntimeError: dictionary changed size during iteration`.

## B. Gestión de recursos

### B1. ¿Las conexiones TCP se cierran al desconectarse un agente?

**Riesgo.** Un cliente que se va, un timeout o un error de protocolo puede dejar el socket,
la tarea y la entrada del registro vivos.

**Resolución.**

- Cada conexión corre en una tarea con `try/finally`.
- En el `finally`: se intenta `writer.close()` y `await writer.wait_closed()` con timeout;
  se cancela la tarea de lectura; se elimina la sesión del registro de forma idempotente.
- Si el cliente ya cerró o hubo `ConnectionResetError`, se ignora el error de cierre.
- Se registra el evento `disconnect` con el motivo (`client_close`, `timeout`,
  `protocol_error`, `replaced`, `server_shutdown`).

**Dónde se implementa.** `server/session.py`, `server/app.py`.

**Prueba de aceptación.** Desconectar abruptamente un agente y verificar que no queda la
sesión en el registro ni una tarea colgada. Repetir con timeout y con mensaje inválido.

### B2. ¿Los procesos hijos terminan correctamente al detener el servidor?

**Riesgo.** El gestor adaptativo es un proceso `spawn`. Si el servidor muere sin avisarle,
puede quedar huérfano.

**Resolución.**

- El servidor es el dueño del proceso gestor: lo crea, lo arranca y lo detiene.
- La parada es cooperativa: se envía una sentinela de `shutdown` y se espera
  `join(manager_stop_timeout_s)`.
- Si no termina, se usa `terminate()`; si todavía sigue vivo, `kill()`; siempre se hace
  `join()` final y `process.close()` para liberar recursos.
- El servidor también instala un `atexit` de respaldo para no dejar el hijo si hay una
  excepción no controlada.
- En Docker, el contenedor usa `init: true` (o `tini`) para que el PID 1 reape los procesos
  hijos correctamente.

**Dónde se implementa.** `server/main.py`, `control/manager.py`, `docker/docker-compose.yml`.

**Prueba de aceptación.** Detener el servidor con SIGTERM y verificar con `ps` que no queda
ningún proceso `manager`/`spawn` vivo. Simular un gestor colgado y verificar que se aplica
`terminate()`/`kill()` dentro del timeout.

### B3. ¿Los hilos notifier y publisher tienen mecanismos de finalización?

**Riesgo.** Un `queue.get()` sin timeout o un `.delay()` bloqueado pueden dejar el proceso
esperando para siempre.

**Resolución.**

- Ambos hilos reciben un `threading.Event` de parada.
- El publisher consume con `get(timeout=...)` y acepta una **sentinela** de fin.
- El notifier hace lo mismo sobre la `mp.Queue` de comandos.
- El publisher configura timeouts de conexión con Redis/Celery para que `.delay()` no quede
  bloqueado indefinidamente.
- Al cerrar: se marca el evento, se envía la sentinela, se hace `join(timeout)` y se
  registra si algún hilo no terminó. Los hilos se crean como `daemon=True` solo como red de
  seguridad; el cierre normal no depende de eso.

**Dónde se implementa.** `server/publisher.py`, `server/notifier.py`.

**Prueba de aceptación.** Iniciar ambos hilos, pedir parada y verificar que terminan dentro
del timeout. Simular Redis lento y verificar que el apagado no queda bloqueado.

### B4. ¿Las conexiones SQLite se cierran incluso ante excepciones?

**Riesgo.** Una conexión abierta o una transacción a medias puede dejar locks o recursos
sin liberar.

**Resolución.** En la arquitectura actual **ya no se usa SQLite**: se usa Postgres. El
principio se mantiene:

- Cada tarea abre su conexión con `psycopg` y la usa dentro de un contexto (`with`) o con
  `try/finally`.
- Ante excepción se hace `rollback()`; al salir se cierra la conexión siempre.
- Si más adelante se usa un pool, el pool se cierra en el apagado del worker/API.
- La API usa conexiones de lectura y las devuelve/cierra en el mismo request.
- No se abre ninguna conexión a la base desde el event loop del receptor.

**Dónde se implementa.** `persistence/db.py`, `persistence/repository.py`,
`workers/tasks.py`, `api/main.py`.

**Prueba de aceptación.** Forzar una excepción dentro de una tarea y verificar que la
conexión queda cerrada y que no hay transacción abierta. Verificar que una tarea posterior
puede escribir normalmente.

### B5. ¿El apagado de Celery no deja tareas en estados inconsistentes?

**Riesgo.** Si el worker muere a mitad de una tarea, Celery puede perderla o reentregarla.
Si la reentrega no es idempotente, se duplican datos.

**Resolución.**

- `acks_late=True`: la tarea se confirma después de completarse; si el worker muere, el
  broker la reentrega.
- `task_reject_on_worker_lost=True`: una tarea de un worker muerto se rechaza/reentrega.
- `worker_prefetch_multiplier=1`: el worker no acapara tareas; el apagado y el reparto son
  más justos.
- Warm shutdown: ante SIGTERM, el worker termina las tareas en curso antes de salir. El
  `stop_grace_period` de Docker debe ser mayor que la tarea más larga.
- Idempotencia: las métricas ya tienen `UNIQUE(agent_id, session_id, seq)` +
  `ON CONFLICT DO NOTHING`; la purga es idempotente por rango de fecha.
- Para eventos, agregamos `event_id TEXT UNIQUE` generado por el productor. Así una
  reentrega de `persist_event` no duplica el historial. Si no se agrega, el sistema queda
  en modo “at-least-once” y puede duplicar eventos; preferimos evitarlo.
- Si el worker es forzado a morir (`kill -9`), la tarea se reentrega; la idempotencia evita
  datos inconsistentes. No prometemos “exactly-once”: prometemos **at-least-once +
  escrituras idempotentes**.

**Dónde se implementa.** `celery_app.py`, `workers/tasks.py`,
`persistence/schema.sql`, `persistence/repository.py`.

**Prueba de aceptación.** Matar un worker con una tarea en curso y verificar que la tarea
se reentrega y que no se duplican métricas/eventos. Detener el worker con SIGTERM y
verificar que termina las tareas en curso antes de salir.

### B6. ¿El servidor puede apagarse con SIGINT y SIGTERM sin dejar procesos huérfanos?

**Riesgo.** Un handler que hace trabajo pesado o un proceso hijo que no se entera de la
señal puede dejar el sistema a medias.

**Resolución.**

- `shutdown.py` ya tiene `ShutdownController`: el handler solo activa un evento. El trabajo
  real se hace en el hilo principal.
- `server/main.py` instala SIGINT/SIGTERM y ejecuta la secuencia de apagado de A5.
- El gestor recibe una sentinela de parada; no depende de heredar el handler de señal.
- El agente también maneja SIGINT/SIGTERM para cerrar su socket y salir limpio.
- En Docker: `STOPSIGNAL SIGTERM`, `init: true`, y `docker stop` con `stop_grace_period`
  suficiente. El `Dockerfile` usa `exec` para que Python sea el PID 1 del proceso y reciba
  la señal.
- Si queda un proceso que no responde, se aplica `terminate()`/`kill()` y se reapea.

**Dónde se implementa.** `shutdown.py`, `server/main.py`, `agent/client.py`,
`docker/docker-compose.yml`, `docker/Dockerfile`.

**Prueba de aceptación.** Enviar SIGINT y SIGTERM al server con agentes conectados y un
gestor activo. Verificar que sale en tiempo acotado, que no quedan procesos hijos y que el
siguiente arranque funciona sin limpiar nada a mano.

### B7. `multiprocessing.Queue`: cierre ordenado y mensajes pendientes

**Riesgo.** `mp.Queue` usa un hilo interno (feeder thread) para enviar datos por el pipe.
Si se cierra mal, el proceso puede quedar esperando en `join_thread()` o perder mensajes
pendientes. Si se usa `cancel_join_thread()` a la ligera, se pueden perder datos sin
registro.

**Resolución.**

- El proceso que crea las colas es el **dueño** y es quien las cierra al final.
- Primero se detienen los productores (notifier, gestor, receptor).
- Se drenan los mensajes pendientes con `get_nowait()` hasta vaciar o hasta el deadline.
- Se envía una sentinela de fin a los consumidores.
- Se llama `close()` y luego `join_thread()` en el proceso dueño, para esperar al feeder
  thread.
- Si el `join_thread()` no termina dentro del timeout porque el otro extremo ya no lee, se
  usa `cancel_join_thread()` **como último recurso**, dejando un log con la cantidad de
  mensajes que podrían haberse perdido.
- Los resultados (`ack`) que no llegan se resuelven por timeout; no se bloquea el apagado
  esperando una confirmación que ya no va a venir.
- Las colas son acotadas: el control tiene un solo comando en vuelo por agente y los
  resultados se descartan si están llenos, así que el drenaje es corto y predecible.

**Dónde se implementa.** `server/main.py`, `server/notifier.py`, `control/manager.py`.

**Prueba de aceptación.** Apagar con comandos y `ack` pendientes en ambas `mp.Queue`.
Verificar que el proceso sale dentro del deadline, que no hay hilos feeder colgados y que
se registra lo que se descartó.

## C. Manejo de errores

### C1. ¿Los errores de conexión TCP se aíslan por agente?

**Riesgo.** Una excepción no capturada en una sesión puede tumbar la tarea de aceptación o
el servidor completo.

**Resolución.**

- Cada conexión tiene su propia tarea y su propio `try/except/finally`.
- Los errores esperables (`ConnectionResetError`, `TimeoutError`, `IncompleteReadError`,
  `ProtocolError`) se registran con `agent_id` y se cierran solo para esa sesión.
- El `accept loop` (`asyncio.start_server`) también captura errores por iteración y sigue
  aceptando conexiones.
- Un fallo de un agente nunca cancela las tareas de los demás.

**Dónde se implementa.** `server/app.py`, `server/session.py`.

**Prueba de aceptación.** Conectar varios agentes, forzar un reset en uno y verificar que
los demás siguen enviando métricas y que el server sigue aceptando conexiones nuevas.

### C2. ¿Un mensaje inválido provoca la desconexión de un solo cliente?

**Riesgo.** Un JSON roto, una línea demasiado larga o un campo faltante podría lanzar una
excepción global.

**Resolución.**

- El framer y el validador lanzan `ProtocolError` (error esperable).
- La sesión responde con un mensaje `error` (si el socket todavía sirve) y cierra **solo esa
  conexión**.
- Se incrementa `invalid_messages_total` y se registra el motivo.
- El servidor y las demás sesiones siguen funcionando.
- Si el mensaje inválido es un intento de autenticación, se cierra sin revelar detalles
  sensibles.

**Dónde se implementa.** `protocol.py`, `server/session.py`.

**Prueba de aceptación.** Enviar JSON inválido, línea mayor al límite, versión incorrecta y
token inválido desde un cliente. Verificar que solo ese cliente se desconecta y que el
resto sigue vivo.

### C3. ¿Las excepciones de los workers se registran adecuadamente?

**Riesgo.** Un `except` silencioso o un log sin contexto hace imposible diagnosticar una
métrica que no se guardó.

**Resolución.**

- Cada tarea envuelve su lógica y registra `logger.exception(...)` con contexto:
  `task_id`, `agent_id`, `session_id`, `seq`, tipo de error y reintento.
- Los errores esperables (duplicado, validación, dato descartado) se registran como
  `INFO`/`WARNING` y no se reintentan.
- Los errores transitorios (Redis/Postgres/timeout) se reintentan con backoff y jitter.
- Los errores inesperados se registran como `ERROR`, se incrementan en
  `internal_errors_total` y se dejan que Celery marque la tarea como fallida; no se
  ocultan.
- El resultado de la tarea devuelve un estado (`stored`, `duplicate`, `dropped`,
  `retry`) para que sea observable.

**Dónde se implementa.** `workers/tasks.py`, `logging.py`, `errors.py`.

**Prueba de aceptación.** Forzar un error de validación, un duplicado, un timeout de DB y
un `RuntimeError` inesperado. Verificar que cada uno tiene nivel, mensaje y política de
reintento distintos.

### C4. ¿Los errores de base de datos se informan y permiten recuperarse?

**Riesgo.** Una conexión rota o una transacción fallida puede dejar el worker atascado o
perder datos posteriores.

**Resolución.**

- Toda operación va en una transacción con `with`/`try/finally`; ante excepción, rollback y
  cierre.
- Se clasifican los errores:
  - `IntegrityError` por `UNIQUE` → duplicado esperado, no es fallo.
  - `OperationalError`/`InterfaceError`/timeout → transitorio, retry con backoff.
  - `ProgrammingError`/error de esquema → inesperado, no retry infinito, alerta.
- Si Postgres no está disponible, la tarea se reintenta; el publisher no bloquea el event
  loop (solo encola). `/health` reporta el estado degradado.
- La purga también es idempotente: si se reintenta, borra el mismo rango sin efectos raros.

**Dónde se implementa.** `persistence/db.py`, `persistence/repository.py`,
`workers/tasks.py`.

**Prueba de aceptación.** Cortar Postgres durante una escritura, verificar rollback,
reintento y recuperación al volver. Insertar un duplicado y verificar que no se reporta
como error inesperado.

### C5. ¿Los fallos de Redis tienen una estrategia de recuperación?

**Riesgo.** Redis es broker de Celery, pub/sub del gestor y almacén de `telemetry:stats`.
Si se cae, el publisher podría bloquearse y congelar el receptor; el gestor podría dejar de
recibir métricas.

**Resolución.**

- El publisher configura timeouts de conexión y captura errores de `kombu`/Redis. Si Redis
  no responde, no bloquea el event loop: incrementa `publish_failures_total` y sigue.
- `metrics_q` se llena y empieza a descartar métricas (política A1); `events_q` entra en
  degradación. El sistema sigue atendiendo heartbeats y conexiones.
- Celery y el gestor reintentan la conexión con backoff. Cuando Redis vuelve, el publisher
  reanuda el envío y el gestor se re-suscribe a `processed_metrics` y `control_override`.
- `/health` y `/stats` exponen el estado degradado (`redis_ok=false`,
  `publish_failures_total`).
- No se guarda un backlog infinito en memoria: se prefiere degradar y recuperar antes que
  agotar RAM. Los datos que sí llegaron a Postgres no se pierden.

**Dónde se implementa.** `celery_app.py`, `server/publisher.py`, `control/manager.py`,
`api/main.py`.

**Prueba de aceptación.** Bajar Redis con agentes conectados: el server sigue respondiendo
y no se cuelga; al levantarlo, el publisher y el gestor se reconectan y el flujo sigue.
Verificar contadores y `/health`.

### C6. ¿Se diferencian los errores esperables de los inesperados?

**Riesgo.** Tratar igual un token inválido, un timeout de red y un bug de programación
lleva a reintentos infinitos o a ocultar fallos.

**Resolución.** Agregamos `telemetry/errors.py` con una taxonomía común:

| Clase | Ejemplos | Acción | ¿Retry? | Nivel |
|---|---|---|---|---|
| `ExpectedError` | token inválido, mensaje inválido, comando duplicado, `QueueFull`, timeout de ack | Cerrar/degradar/contar; no es un bug | No | `INFO`/`WARNING` |
| `TransientError` | reset TCP, timeout de Redis/Postgres, broker no disponible | Backoff + jitter; reintentar | Sí, acotado | `WARNING` |
| `PermanentError` | esquema incompatible, configuración inválida, violación de contrato no esperada | Fallar rápido; no reintentar | No | `ERROR` |
| `UnexpectedError` | `RuntimeError`, `KeyError`, bug | Log con traceback; marcar tarea fallida; alertar | No automático | `ERROR` |

- El productor decide el nivel y la política, no el `except` genérico.
- Los errores esperables no ensucian las métricas de fallos internos.
- Los inesperados nunca se silencian.

**Dónde se implementa.** `errors.py` (nuevo), `protocol.py`, `server/session.py`,
`server/publisher.py`, `workers/tasks.py`, `persistence/db.py`.

**Prueba de aceptación.** Tests unitarios que verifiquen la clase, el nivel y la política
de reintento para cada tipo. Un `UnexpectedError` debe aparecer con traceback y no
reintentarse infinitamente.

## Ajustes concretos que agregamos al diseño

| Ajuste | Antes | Ahora |
|---|---|---|
| Límite de `events_q` | “no descartable” sin tope explícito | Cola acotada con política de degradación y contador de overflow |
| Orden de comandos | `command_id` suelto | Un solo comando en vuelo por agente + FIFO + lock de escritura |
| `ack` tardío | No definido | `deadline`, `ack_late`, `stale_ack_total`; no cambia estado |
| Decisiones simultáneas | “gestor único” implícito | `decision_in_flight` + dedupe por `(session_id, seq)` explícitos |
| Cierre de hilos | Sin mecanismo detallado | `stop_event`, sentinela, timeouts y `join()` |
| Cierre de proceso gestor | Sin detalle | `join` → `terminate` → `kill` + `process.close()` |
| `mp.Queue` | Sin detalle | Drenaje, `close()`, `join_thread()`, `cancel_join_thread()` como último recurso |
| Eventos idempotentes | No explícito | `event_id TEXT UNIQUE` para reentrega de Celery |
| Errores | Mezclados | `errors.py` con `Expected`, `Transient`, `Permanent`, `Unexpected` |
| Configuración | Dispersa | Límites y timeouts como parámetros de `Settings` |

### Parámetros propuestos

Son valores iniciales, ajustables con pruebas de carga:

| Parámetro | Valor inicial | Para qué |
|---|---:|---|
| `metrics_queue_maxsize` | 10 000 | Tope de métricas en memoria |
| `events_queue_maxsize` | 5 000 | Tope de eventos/liveness antes de degradar |
| `control_queue_maxsize` | 1 000 | Comandos gestor → receptor |
| `result_queue_maxsize` | 1 000 | `ack`/timeout receptor → gestor |
| `command_ack_timeout_s` | 5 | Deadline de confirmación por comando |
| `shutdown_drain_deadline_s` | 5 | Tiempo máximo para drenar colas |
| `thread_join_timeout_s` | 5 | Espera de publisher/notifier |
| `manager_stop_timeout_s` | 5 | Espera del proceso gestor antes de `terminate()` |
| `max_inflight_commands_per_agent` | 1 | Evita comandos encadenados sin confirmar |

## Pruebas de aceptación que hay que agregar

| Prueba | Qué demuestra | Fase |
|---|---|---|
| `test_metrics_queue_full_drops_without_blocking` | A1 | 6 |
| `test_events_queue_full_degrades_and_keeps_heartbeats` | A1 | 6 |
| `test_control_commands_single_inflight_and_ordered` | A2 | 7 |
| `test_late_ack_is_ignored_and_persisted_as_ack_late` | A3 | 7 |
| `test_duplicate_metric_does_not_duplicate_decision` | A4 | 7 |
| `test_shutdown_drains_queues_with_deadline` | A5 | 6–7 |
| `test_session_registry_is_only_mutated_by_event_loop` | A6 | 6 |
| `test_tcp_session_closes_on_disconnect_timeout_and_error` | B1 | 6 |
| `test_manager_process_is_terminated_if_it_does_not_stop` | B2 | 6–7 |
| `test_publisher_and_notifier_threads_join_on_stop` | B3 | 6 |
| `test_db_connection_closed_on_exception` | B4 | 3–4 |
| `test_celery_redelivery_is_idempotent_for_metrics_and_events` | B5 | 4 |
| `test_sigint_and_sigterm_leave_no_orphan_processes` | B6 | 6, 9 |
| `test_mp_queue_shutdown_with_pending_messages` | B7 | 6–7 |
| `test_tcp_error_isolated_to_one_agent` | C1 | 6 |
| `test_invalid_message_disconnects_only_that_client` | C2 | 2, 6 |
| `test_worker_exception_logs_context_and_retry_policy` | C3 | 4 |
| `test_db_error_rolls_back_and_retries_transient` | C4 | 3–4 |
| `test_redis_down_does_not_block_and_recovers` | C5 | 4, 6 |
| `test_error_taxonomy_maps_to_expected_policy` | C6 | 2–6 |

## Explicación corta para el oral

“El sistema separa dos planos: **datos** y **control**. Los datos (métricas) pueden
descartarse si las colas se saturan; el control no se descarta, pero tiene un **solo comando
en vuelo por agente**, con `command_id` y deadline. El gestor es un único proceso serial,
así que no hay dos decisiones simultáneas sobre el mismo agente; un `ack` tardío se ignora
y se registra como `ack_late`. El cierre es ordenado: se deja de aceptar, se drenan las
colas con deadline, se detienen hilos y procesos, y recién después se cierran las colas y
las conexiones. Los errores se clasifican en esperables, transitorios, permanentes e
inesperados: cada uno tiene una política distinta. No prometemos *exactly-once*; usamos
*at-least-once* con escrituras idempotentes.”

## Checklist de cierre de este anexo

- [ ] Agregar `errors.py` con la taxonomía C6.
- [ ] Acotar `events_q` y definir la degradación A1.
- [ ] Implementar el ciclo de vida del comando (A2/A3/A4).
- [ ] Implementar la secuencia de apagado (A5/B2/B3/B6/B7).
- [ ] Agregar `event_id` a `events` para idempotencia (B5).
- [ ] Configurar Celery con `acks_late` y límites de tiempo (B5).
- [ ] Agregar las pruebas de la tabla anterior.
- [ ] Actualizar `ROADMAP.md`/`TODO.md` cuando se implementen las fases.
