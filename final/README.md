# Proyecto de Telemetría y Monitoreo Distribuido

Pipeline de telemetría con **recolección adaptativa**, inspirado en la arquitectura
conceptual de OpenTelemetry.

Agentes instalados en los equipos monitoreados recolectan métricas (CPU, RAM, disco) y las
envían por **TCP** a un servidor central. El servidor recibe conexiones concurrentes con
**asyncio**, procesa las métricas en paralelo con **Celery/Redis**, las persiste en
**Postgres** y las expone por **HTTP (FastAPI)** para un **dashboard** web. Cuando la CPU de
un equipo supera un umbral de forma sostenida, el servidor le pide al agente que **suba su
frecuencia de muestreo**, y la restablece cuando se normaliza (con **histéresis**).

> **Estado actual:** Fases 1–9 implementadas (paquete/CLI/config, protocolo NDJSON,
> persistencia Postgres, tareas Celery + worker/`purge`, agente, receptor asyncio,
> gestor adaptativo, API FastAPI, dashboard y stack Docker Compose con demos).
> Queda pendiente Fase 10 (integración/calidad final). Ver [`ROADMAP.md`](ROADMAP.md).

## Componentes (arquitectura objetivo)

| Componente | Qué hace |
|---|---|
| **Agente** | Recolecta con `psutil` y envía NDJSON por TCP; aplica comandos de control. |
| **Receptor** | Servidor `asyncio` multi-conexión; valida framing y encola tareas en Celery. |
| **Gestor Adaptativo** | Proceso con estado; decide cambios de intervalo y los envía por IPC. |
| **Worker (Celery)** | Procesamiento y persistencia en Postgres (cola `tasks`, escalable). |
| **Postgres** | Persistencia de métricas, eventos y estado de agentes. |
| **FastAPI + Dashboard** | Consulta y visualización web. |

## Requisitos que cubre la arquitectura (a implementar en fases 2–10)

- Sockets con clientes múltiples concurrentes.
- Mecanismos de IPC (`multiprocessing.Queue`).
- Asincronismo de I/O (`asyncio`).
- Cola de tareas distribuidas (Celery + Redis).
- Parseo de argumentos por CLI (`argparse`).

## Uso previsto (CLI)

Estos comandos ejecutan los procesos implementados hasta Fase 8.

```bash
# Servidor receptor + gestor adaptativo (en el host del servidor)
telemetry server --bind 0.0.0.0:9000
# (server lanza el gestor; "telemetry manager" sirve para correrlo standalone en dev)

# Worker Celery (escalable)
telemetry worker --queue tasks --concurrency 4

# Purga manual por retención
telemetry purge --days 7

# API + dashboard
telemetry api --host 0.0.0.0 --port 8000

# Agente (en cada equipo monitoreado)
telemetry agent --server 10.0.0.5:9000 --interval 10 --auth-token "$TELEMETRY_AUTH_TOKEN"
```

La configuración sigue la precedencia `CLI > variables de entorno (TELEMETRY_*) > archivo
TOML > defaults`.

## Documentación

- [`doc/Propuesta_Final_Arquitectura_Telemetria_Definitiva-v2.docx`](doc/Propuesta_Final_Arquitectura_Telemetria_Definitiva-v2.docx) — **documento final** (arquitectura Postgres + worker Celery escalable, sin `beat`).
- [`doc/observaciones_profesor.md`](doc/observaciones_profesor.md) — anexo con las observaciones del profesor, su resolución y criterios de aceptación ([versión Word](doc/Observaciones_Profesor.docx)).
- [`ROADMAP.md`](ROADMAP.md) — plan de implementación paso a paso (fases, orden y criterios).
- [`comandos/README.md`](comandos/README.md) — instalación, pruebas y comandos por fase.
- [`doc/descripcion.md`](doc/descripcion.md) — descripción y flujo.
- [`doc/arquitectura.md`](doc/arquitectura.md) — diagrama y mecanismos.
- [`doc/entidades.md`](doc/entidades.md) — funcionalidades por entidad.
- [`doc/decisiones.md`](doc/decisiones.md) — decisiones de diseño y justificación.
- [`INFO.md`](INFO.md) — informe de decisiones principales.
- [`INSTALL.md`](INSTALL.md) — instalación y despliegue.
- [`TODO.md`](TODO.md) — mejoras y pendientes.
- Diagramas: [`doc/arquitectura.png`](doc/arquitectura.png) (con panel de notas) y
  [`doc/arquitectura_sin_notas.png`](doc/arquitectura_sin_notas.png) (versión limpia).
  SVG editables: [`doc/arquitectura.svg`](doc/arquitectura.svg) y
  [`doc/arquitectura_sin_notas.svg`](doc/arquitectura_sin_notas.svg).
