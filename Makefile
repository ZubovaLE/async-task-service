REPLICAS ?= 1

.PHONY: up build down logs ps test

up:
	docker compose up -d --build --scale app=$(REPLICAS)

build:
	docker compose build app

down:
	docker compose down

logs:
	docker compose logs -f app

ps:
	docker compose ps

test:
	mvn clean verify