COMPOSE ?= docker compose --env-file .env -f infra/docker-compose.yml

.PHONY: up up-mongo-local streaming-start streaming-stop down

up:
	$(COMPOSE) up -d --build

up-mongo-local:
	$(COMPOSE) --profile mongo-local up -d --build mongo mongo-express

streaming-start:
	$(COMPOSE) --profile streaming up -d --build

streaming-stop:
	$(COMPOSE) --profile streaming stop

down:
	$(COMPOSE) down