# Imagen base del proyecto (Fase 0).
# El contexto de build es la carpeta final/:
#   docker build -f docker/Dockerfile .
# Por eso todos los COPY son relativos a final/ (pyproject.toml, src/, etc.).

# syntax=docker/dockerfile:1
FROM python:3.11-slim

# Buenas prácticas para contenedores Python:
# - no escribir .pyc en la imagen,
# - logs sin buffer (visibles al instante),
# - sin caché de pip (imagen más chica).
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Copiamos lo mínimo para construir e instalar el paquete:
# - pyproject.toml: definición del paquete y del console script,
# - README.md: referenciado por `readme = "README.md"`,
# - requirements.txt: fuente de dependencias dinámicas,
# - src/: código del paquete (src layout).
COPY pyproject.toml README.md requirements.txt ./
COPY src ./src

# Instalación NO editable: el paquete queda dentro de site-packages y la imagen
# no depende de /app en runtime. Se respeta package-dir = {"" = "src"}.
RUN pip install .

# Config de ejemplo; en compose se sobrescribe con un volumen o variables.
COPY config.example.toml ./

# `telemetry` es el console script generado por pip a partir de project.scripts.
# Cada servicio de compose reemplaza el CMD con su subcomando (server, agent...).
ENTRYPOINT ["telemetry"]
CMD ["--help"]
