# Instalación y despliegue

## Prerequisitos

- Python 3.11+ (para `tomllib`).
- Redis 6+ (broker de Celery y pub/sub).
- Docker + Docker Compose (opcional, para el despliegue completo).

## Opción A — Docker Compose (recomendado)

```bash
git clone https://github.com/LucianoFarazUM/Proyecto-Compu-II.git
cd final
cp .env.example .env          # editar TELEMETRY_AUTH_TOKEN y demás
docker compose -f docker/docker-compose.yml up --build
```

Servicios levantados:

| Servicio | Puerto | Descripción |
|---|---|---|
| `redis` | 6379 (interno) | broker/backend + pub/sub |
| `server` | 9000 | receptor TCP + gestor adaptativo |
| `worker-processing` | — | Celery, cola `processing` |
| `worker-persistence` | — | Celery, cola `persistence` (`concurrency=1`) |
| `beat` | — | tareas periódicas (purga) |
| `api` | 8000 | FastAPI (dashboard) |

Dashboard: `http://localhost:8000/` (si se sirve junto a la API) o abriendo
`dashboard/index.html` configurado con la URL de la API.

Para correr agentes de demostración:

```bash
docker compose -f docker/docker-compose.yml --profile demo up
```

## Opción B — Instalación local

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .        # instala el entrypoint "telemetry"
```

Levantar los servicios (en terminales separadas) tras iniciar Redis:

```bash
telemetry server   --bind 0.0.0.0:9000
telemetry worker   --queue processing  --concurrency 4
telemetry worker   --queue persistence --concurrency 1
telemetry beat     --purge-days 7
telemetry api       --host 0.0.0.0 --port 8000
telemetry agent     --server 127.0.0.1:9000 --interval 10 --token "$TELEMETRY_AUTH_TOKEN"
```

## Configuración

Precedencia: **CLI > variables de entorno > archivo TOML > defaults**.

Variables de entorno principales (prefijo `TELEMETRY_`):

| Variable | Ejemplo | Uso |
|---|---|---|
| `TELEMETRY_REDIS_URL` | `redis://localhost:6379/0` | broker/backend/pub-sub |
| `TELEMETRY_DB_PATH` | `/data/telemetry.db` | ruta SQLite |
| `TELEMETRY_AUTH_TOKEN` | `cambiar-esto` | token agente/API |
| `TELEMETRY_BIND` | `0.0.0.0:9000` | bind del receptor |
| `TELEMETRY_PURGE_DAYS` | `7` | retención de datos |
| `TELEMETRY_INTERVAL_NORMAL` | `10` | intervalo normal (s) |
| `TELEMETRY_INTERVAL_INTENSIVE` | `1` | intervalo intensivo (s) |

Archivo `config.toml` de ejemplo:

```toml
redis_url  = "redis://localhost:6379/0"
db_path    = "./telemetry.db"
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

## Pruebas

```bash
pip install pytest
pytest -q
```

Demo manual guionizado:

```bash
bash scripts/demo_basic.sh
bash scripts/demo_recovery.sh
```

## Notas

- `worker-persistence` debe correr en el **mismo host** que el archivo SQLite y con
  `concurrency=1` (escritor único).
- El gestor adaptativo comparte `multiprocessing.Queue` con el receptor: deben estar en el
  **mismo host/contenedor**.
- TLS/mTLS no está incluido (ver `TODO.md`); usar el token sobre LAN de confianza.
