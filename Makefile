COMPOSE ?= docker compose --env-file .env -f infra/docker-compose.yml

.PHONY: up pipeline connectors ps logs up-mongo-local streaming-start streaming-stop down

up:
	$(COMPOSE) up -d --build

pipeline:
	@if [ -n "$$($(COMPOSE) ps -q producer)" ]; then $(COMPOSE) stop producer; fi
	$(COMPOSE) --profile streaming up -d --build kafka connect kafka-ui kafka-exporter prometheus grafana
	$(COMPOSE) --profile mongo-local up -d --wait --wait-timeout 120 mongo
	$(MAKE) connectors
	$(COMPOSE) --profile streaming up -d --build spark-streaming
	$(COMPOSE) up -d --build producer

connectors:
	bash connectors/deploy.sh

ps:
	$(COMPOSE) --profile streaming ps

logs:
	$(COMPOSE) --profile streaming logs -f producer connect spark-streaming

up-mongo-local:
	$(COMPOSE) --profile mongo-local up -d --build mongo mongo-express

streaming-start:
	$(COMPOSE) --profile streaming up -d --build

streaming-stop:
	$(COMPOSE) --profile streaming stop

down:
	$(COMPOSE) down