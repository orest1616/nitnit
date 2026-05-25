DC = docker compose
DIR = $(shell pwd)

.PHONY: up down build rebuild restart logs ps clean nuke docker

## Зібрати образи і запустити всі сервіси (з кешем)
docker:
	$(DC) build
	$(DC) up -d
	$(DC) ps

## Запустити всі сервіси (якщо образи вже є)
up:
	$(DC) up -d

## Зупинити всі сервіси
down:
	$(DC) down

## Зібрати образи (з кешем)
build:
	$(DC) build

## Повністю перезібрати і запустити (без кешу) ← головна команда
rebuild:
	$(DC) down
	$(DC) build --no-cache
	$(DC) up -d
	$(DC) ps

## Перезапустити без перезбірки
restart:
	$(DC) restart

## Логи всіх сервісів (Ctrl+C щоб вийти)
logs:
	$(DC) logs -f

## Логи окремого сервісу: make logs-api / logs-cam / logs-mtx
logs-api:
	$(DC) logs -f api-service

logs-cam:
	$(DC) logs -f camera-simulator

logs-mtx:
	$(DC) logs -f mediamtx

logs-upload:
	$(DC) logs -f upload-streamer

logs-tester:
	$(DC) logs -f stream-tester

## Тест швидкості старту HLS (потрібен запущений стек)
test-latency:
	curl -sf "http://localhost:8083/test/latency?camera_id=cam1" | python3 -m json.tool

## Статус контейнерів
ps:
	$(DC) ps

## Видалити зупинені контейнери та невикористані образи (зберігає volume з відео)
clean:
	$(DC) down
	docker image prune -f

## Повне скидання: контейнери + образи + volume з завантаженими відео
nuke:
	$(DC) down -v --rmi all
	docker system prune -f
