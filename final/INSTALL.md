# Instalación y despliegue

> **Estado actual:** Fases 1–3. Ya existen el paquete, la CLI/configuración, el
> protocolo NDJSON y la persistencia Postgres; los subcomandos todavía son *stubs*
> (salen con código 1). Redis y el despliegue completo se usan en fases posteriores
> (ver `ROADMAP.md`).

## Prerequisitos

- Python 3.11+ (para `tomllib`).
- Para fases futuras: Redis 6+, Postgres 16+ y Docker + Docker Compose. **No hacen
  falta todavía** para instalar, ejecutar `telemetry --help` ni correr los tests.

## Instalación local (disponible en Fase 1)

Desde la raíz del repo:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e "./final[dev]"   # entrypoint "telemetry" + pytest
telemetry --version
telemetry --help
```

Los subcomandos ya validan flags y resuelven configuración, pero avisan que la
lógica llega en una fase posterior:

```bash
telemetry server --bind 0.0.0.0:9000
telemetry worker --queue tasks --concurrency 4
telemetry api --host 0.0.0.0 --port 8000
telemetry agent --server 127.0.0.1:9000 --interval 10 --auth-token "$TELEMETRY_AUTH_TOKEN"
```

## Pruebas

Desde la raíz del repo:

```bash
./.venv/bin/python3 -m pytest -q final/tests
```

Esperado (Fases 1–3): **66 passed**.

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

## Docker (solo imagen base disponible)

El contexto de build es `final/`:

```bash
cd final
docker build -f docker/Dockerfile -t telemetry:dev .
docker run --rm telemetry:dev --version
docker run --rm telemetry:dev --help
```

## Pendiente (fases futuras)

Todavía **no existen** el stack completo ni la demo; se agregan en el roadmap:

- `docker/docker-compose.yml` (Postgres, Redis, server, worker, API): Fase 9.
- `dashboard/index.html` y la API real: Fase 8.
- `scripts/demo_basic.sh` y `scripts/demo_recovery.sh`: Fase 10.
- `telemetry purge` conectado al repositorio Postgres: Fase 4.

## Notas

- El gestor adaptativo comparte `multiprocessing.Queue` con el receptor: deben estar en el
  **mismo host/contenedor**.
- El worker Celery es escalable (`concurrency=N`); no hay worker de persistencia dedicado.
- No se usa Celery Beat: la purga es manual/cron (`telemetry purge`).
- TLS/mTLS no está incluido (ver `TODO.md`); usar el token sobre LAN de confianza.
