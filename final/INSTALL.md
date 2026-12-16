# Instalación y despliegue

> **Estado actual:** Fases 1–10 implementadas (paquete/CLI/config, protocolo NDJSON,
> persistencia Postgres, tareas Celery + worker/`purge`, agente, receptor asyncio,
> gestor adaptativo, API FastAPI, dashboard, stack Docker Compose con demos e integración/calidad final). Ver [`ROADMAP.md`](ROADMAP.md).

## Prerequisitos

- Python 3.11+ (para `tomllib`).
- Para fases futuras: Redis 6+, Postgres 16+ y Docker + Docker Compose. **No hacen
  falta todavía** para instalar, ejecutar `telemetry --help` ni correr los tests.

## Instalación local

Desde la raíz del repo:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e "./final[dev]"   # entrypoint "telemetry" + pytest
telemetry --version
telemetry --help
```

Comandos implementados (hasta Fase 8):

```bash
telemetry worker --queue tasks --concurrency 1 --config final/config.example.toml
telemetry purge --days 7 --config final/config.example.toml
telemetry server --bind 127.0.0.1:9000 --config final/config.example.toml
telemetry manager --config final/config.example.toml
telemetry api --host 127.0.0.1 --port 8000 --config final/config.example.toml
telemetry agent --server 127.0.0.1:9000 --agent-id host-1 --interval 10
```

`telemetry server` lanza el gestor adaptativo automáticamente; `telemetry manager` lo
ejecuta standalone para desarrollo. El dashboard está en `http://127.0.0.1:8000/dashboard/`
y requiere pegar el token Bearer en el campo de la barra superior.

## Pruebas

Desde la raíz del repo:

```bash
./.venv/bin/python3 -m pytest -q final/tests
```

Esperado: **107 passed**.

Lint y formato:

```bash
cd final
python3 -m ruff format --check .
python3 -m ruff check .
```

## Configuración

Precedencia: **CLI > variables de entorno > archivo TOML > defaults**.

Variables de entorno principales (prefijo `TELEMETRY_`):

| Variable | Ejemplo | Uso |
|---|---|---|
| `TELEMETRY_REDIS_URL` | `redis://localhost:6379/0` | broker/backend/pub-sub |
| `TELEMETRY_DB_URL` | `postgresql://telemetry:telemetry@localhost:5432/telemetry` | URL de Postgres |
| `TELEMETRY_AUTH_TOKEN` | `cambiar-esto` | token agente/API |
| `TELEMETRY_BIND` | `0.0.0.0:9000` | bind del receptor |
| `TELEMETRY_PURGE_DAYS` | `7` | retención de datos |
| `TELEMETRY_INTERVAL_NORMAL` | `10` | intervalo normal (s) |
| `TELEMETRY_INTERVAL_INTENSIVE` | `1` | intervalo intensivo (s) |

Archivo `config.toml` de ejemplo:

```toml
redis_url  = "redis://localhost:6379/0"
db_url     = "postgresql://telemetry:telemetry@localhost:5432/telemetry"
auth_token = "cambiar-esto"

[server]
bind = "0.0.0.0:9000"

[control]
interval_normal    = 10
interval_intensive = 1
trigger_threshold  = 90
trigger_sustain    = 5     # muestras/segundos sostenidos por encima del umbral
recover_threshold  = 75
recover_sustain    = 30    # segundos por debajo para volver a normal
min_dwell          = 30    # tiempo mínimo en un estado (anti-flapping)
max_intensive_agents = 10  # salvaguarda de carga

[retention]
purge_days = 7
```

También se puede partir de [`config.example.toml`](config.example.toml) o cargar
[`.env.example`](.env.example) manualmente (`set -a; source ...; set +a`).

## Docker Compose

El contexto de build es `final/`. Copiar `.env.example` a `.env` y ajustar el token:

```bash
cd final
cp .env.example .env
docker compose -f docker/docker-compose.yml config --quiet
docker compose -f docker/docker-compose.yml up --build -d
docker compose -f docker/docker-compose.yml ps
```

El dashboard queda en `http://localhost:8000/dashboard/`. Para levantar agentes de
demostración (escalables):

```bash
docker compose -f docker/docker-compose.yml --profile demo up -d --scale agent=3
```

Los scripts `scripts/demo_basic.sh` y `scripts/demo_recovery.sh` automatizan el flujo
feliz y la recuperación (parar/levantar worker y Redis). También están en `make demo`,
`make recovery`, `make up`, `make down`, `make logs` y `make test`.

## Deuda declarada

- Batería de carga con 10/50/200 agentes (no incluida en esta entrega).
- `telemetry purge`: implementado en Fase 4 (ejecución manual/síncrona).

## Notas

- El gestor adaptativo comparte `multiprocessing.Queue` con el receptor: deben estar en el
  **mismo host/contenedor**.
- El worker Celery es escalable (`concurrency=N`); no hay worker de persistencia dedicado.
- No se usa Celery Beat: la purga es manual/cron (`telemetry purge`).
- TLS/mTLS no está incluido (ver `TODO.md`); usar el token sobre LAN de confianza.
