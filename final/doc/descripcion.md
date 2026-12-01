# Descripción de la aplicación

**Pipeline de Telemetría y Monitoreo Distribuido con Recolección Adaptativa**
Subconjunto funcional inspirado en la arquitectura conceptual de OpenTelemetry.

## Qué quiero armar

Quiero armar un sistema **cliente-servidor** de monitoreo de infraestructura. En cada
equipo monitoreado corre un **agente** (proceso Python) que recolecta métricas del
sistema operativo (CPU, RAM, disco) y las envía por **TCP** a un **servidor receptor**
central. El servidor recibe las métricas de **muchos agentes a la vez**, las procesa en
paralelo, las persiste en una base de datos y las expone por **HTTP** para que un
**dashboard** web las visualice.

El aporte distintivo es la **recolección adaptativa**: el servidor evalúa la CPU de cada
equipo y, cuando detecta que está saturada de forma sostenida, le pide al agente que
**suba temporalmente su frecuencia de muestreo** (de 10 s a 1 s). Cuando la situación se
normaliza (con **histéresis** para evitar oscilaciones), le pide que vuelva al intervalo
normal. El envío de un comando no se da por aplicado hasta recibir una **confirmación**
del agente.

## Problema que resuelve

En entornos con varias computadoras o servidores, monitorear métricas de forma
centralizada es difícil: muestrear siempre rápido genera tráfico y carga innecesarios, y
muestrear siempre lento hace perder detalle justo cuando ocurre un incidente. Este
sistema resuelve ese compromiso con **muestreo adaptativo**: detalle fino solo cuando
hace falta, bajo costo el resto del tiempo.

## Quién envía qué y quién hace qué (en una frase por actor)

- El **agente** mide con `psutil`, abre una conexión TCP persistente y envía líneas
  **NDJSON** (una métrica por línea) con `agent_id`, `session_id`, `seq`, timestamp y
  valores. Recibe comandos de control y responde con `ack`.
- El **receptor** acepta conexiones concurrentes con **asyncio**, valida el framing y
  encola los mensajes en una cola acotada **thread-safe** (`queue.Queue(maxsize)`) con
  `put_nowait()` (no bloqueante); un **hilo publicador** la consume y ejecuta el `.delay()`
  de **Celery/Redis** (cola de tareas distribuidas) fuera del event loop. Los eventos
  (connect/disconnect/heartbeat/dropped) se entregan a ese mismo hilo publicador (cola
  prioritaria) con routing a la cola de persistencia.
- Los **workers de procesamiento** (Celery) validan, normalizan y agregan las métricas.
- Un **único worker de persistencia** (Celery, `concurrency=1`) escribe en **SQLite**,
  garantizando un solo escritor.
- El **gestor adaptativo** (proceso local con estado) evalúa umbrales e **histéresis** por
  agente y envía comandos al receptor por **IPC** (`multiprocessing.Queue`); el receptor
  los transmite por el socket TCP existente.
- La **API FastAPI** consulta SQLite (`PRAGMA query_only=1`) y expone métricas, eventos y estado de agentes.
- El **dashboard** web consume la API por HTTP con polling.

## Dónde se usa cada herramienta de la cátedra

- **Sockets concurrentes:** conexión TCP persistente agente↔receptor, muchas sesiones a
  la vez.
- **Asincronismo de I/O:** `asyncio` / event loop en el receptor para administrar todas
  las conexiones sin un hilo por agente.
- **IPC:** `multiprocessing.Queue` (y colas de estado) entre el gestor adaptativo y el
  receptor, dentro del host del servidor.
- **Cola de tareas distribuidas:** Celery + Redis para el procesamiento de métricas, con
  routing a colas `processing` y `persistence`.
- **Parseo por CLI:** un único entrypoint con subcomandos (`agent`, `server`, `manager`,
  `worker`, `beat`, `api`, `purge`), configurable por flags, archivo TOML y variables de
  entorno.

## Flujo resumido

```
Agente --TCP/NDJSON--> Receptor (asyncio) --put_nowait--> queue.Queue --> hilo publicador --.delay()--> Redis/Celery
Receptor <--mp.Queue (IPC)--> Gestor Adaptativo
Celery: processing (c=N) --persist_metric--> persistence (c=1) --INSERT OR IGNORE--> SQLite (WAL)
Workers processing --pub processed_metrics--> Gestor Adaptativo
Server + Gestor --stats hash--> Redis telemetry:stats <--lee-- FastAPI
FastAPI --SQL (query_only)--> SQLite --HTTP--> Dashboard
```
