# Comandos de ejecución

Guía paso a paso para instalar, verificar y ejecutar el proyecto por fases.
Cada bloque indica **desde qué carpeta** correrlo y qué se espera ver.

> Nota: hasta la Fase 3 inclusive los subcomandos son stubs (parsean config y
> salen con código 1). A medida que se implementen fases, se agregan acá los
> comandos reales.

## 0. Preparar entorno (una vez)

Desde la raíz del repo:

```bash
cd "/home/luciano/Descargas/proyecto compu 2/Proyecto-Compu-II"
python3 -m venv .venv
source .venv/bin/activate
pip install -e "./final[dev]"
```

Para sesiones siguientes (solo activar):

```bash
cd "/home/luciano/Descargas/proyecto compu 2/Proyecto-Compu-II"
source .venv/bin/activate
```

## 1. Verificar instalación / CLI (Fase 0-1)

```bash
telemetry --version
telemetry --help
telemetry server --help
telemetry agent --help
python -m telemetry --help
```

Esperado: `telemetry 0.1.0` y los 6 subcomandos (`agent`, `server`, `manager`,
`worker`, `api`, `purge`).

## 2. Ejecutar stubs con config (Fase 1)

Los comandos parsean flags, resuelven Settings (CLI > env > TOML > defaults),
configuran logging y salen con código 1 indicando la fase pendiente.

```bash
telemetry agent --server 127.0.0.1:9000 --interval 10 --auth-token MI_TOKEN
telemetry server --bind 0.0.0.0:9000 --log-level DEBUG
telemetry worker --queue tasks --concurrency 4
telemetry api --host 0.0.0.0 --port 8000
```

Para ver la precedencia (CLI pisa env):

```bash
TELEMETRY_BIND=1.1.1.1:1111 telemetry server --bind 2.2.2.2:2222 --log-level DEBUG
```

## 3. Config por archivo TOML (Fase 1)

```bash
cp final/config.example.toml final/config.toml
# editar final/config.toml según el entorno
telemetry server --config final/config.toml --log-level DEBUG
```

Si se usa `.env` (no se carga solo; hay que exportarlo):

```bash
cp final/.env.example final/.env
# editar final/.env
set -a; source final/.env; set +a
telemetry server --log-level DEBUG
```

> `.env` está ignorado por git. Nunca commitear tokens reales.

## 4. Tests

Desde `final/` (con el paquete instalado o con PYTHONPATH):

```bash
cd final
pytest -q
```

Alternativa sin instalar el paquete:

```bash
cd final
PYTHONPATH=src python3 -m pytest -q
```

Esperado (Fases 1–3): `66 passed`.

## 5. Docker (imagen base)

El contexto de build es `final/`. Rebuild cuando cambie el código.

```bash
cd final
docker build -f docker/Dockerfile -t telemetry:dev .
docker run --rm telemetry:dev --version
docker run --rm telemetry:dev --help
docker run --rm telemetry:dev server --bind 0.0.0.0:9000
```

## 6. Fases pendientes (se completan más adelante)

Fases 1–3 completadas: paquete/CLI/configuración, protocolo NDJSON y persistencia
Postgres.

- **Fase 4**: Redis + Celery worker (cola `tasks`, escalable).
- **Fase 5**: `telemetry agent` enviando métricas reales.
- **Fase 6**: `telemetry server` receptor asyncio.
- **Fase 7**: gestor adaptativo / control.
- **Fase 8**: `telemetry api` + dashboard.
- **Fase 9**: `docker compose up`.
- **Fase 10**: demo e2e / calidad.
