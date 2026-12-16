COMPOSE = docker compose -f docker/docker-compose.yml

.PHONY: up down logs test demo recovery

up:
	$(COMPOSE) up --build -d

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

test:
	python3 -m pytest -q tests

demo:
	bash scripts/demo_basic.sh

recovery:
	bash scripts/demo_recovery.sh
