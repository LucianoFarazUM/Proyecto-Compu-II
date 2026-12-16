# Comandos de ejecución

Guía paso a paso para instalar, verificar y ejecutar el proyecto por fases.
Cada bloque indica **desde qué carpeta** correrlo y qué se espera ver.

> Estado: Fases 1–9 implementadas. Queda pendiente la Fase 10 (integración/calidad final).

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

## 2. Ejecutar procesos implementados (Fases 4–8)

Requieren Redis y Postgres para worker/purge; server/agent usan TCP+protocolo.

```bash
# Terminal A: worker Celery (cola única tasks)
telemetry worker --queue tasks --concurrency 1 --redis-url redis://localhost:6379/0 --db-url postgresql://telemetry:telemetry@localhost:5432/telemetry

# Terminal B: receptor asyncio (lanza también el gestor adaptativo)
telemetry server --bind 0.0.0.0:9000 --auth-token MI_TOKEN --redis-url redis://localhost:6379/0

# Gestor standalone (solo en desarrollo; no hace falta con telemetry server)
telemetry manager --config final/config.example.toml

# Terminal C: agente
telemetry agent --server 127.0.0.1:9000 --agent-id host-1 --interval 10 --auth-token MI_TOKEN

# Terminal D: API + dashboard
telemetry api --host 0.0.0.0 --port 8000 --auth-token MI_TOKEN --redis-url redis://localhost:6379/0 --db-url postgresql://telemetry:telemetry@localhost:5432/telemetry

# Purga manual (sin Celery Beat)
telemetry purge --days 7 --db-url postgresql://telemetry:telemetry@localhost:5432/telemetry
```

El dashboard se abre en `http://127.0.0.1:8000/dashboard/`. Pegar el mismo token
usado por `--auth-token` en el campo superior; se guarda solo en `sessionStorage`.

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

Esperado: `105 passed` (o más al avanzar fases).

## 5. Docker (imagen base)

El contexto de build es `final/`. Rebuild cuando cambie el código.

```bash
cd final
docker build -f docker/Dockerfile -t telemetry:dev .
docker run --rm telemetry:dev --version
docker run --rm telemetry:dev --help
docker run --rm telemetry:dev server --bind 0.0.0.0:9000
```

## 6. Fases pendientes

Completadas: 1–9.

- **Fase 10**: integración e2e / calidad final.

```bash
cd final
cp .env.example .env
make up
make demo
make recovery
make logs
```
