.PHONY: tidy build up down load logs

tidy:
	go mod tidy

build: tidy
	go build ./...

up:
	docker compose up --build -d
	@echo "Dashboard: http://localhost:8000   Envoy admin: http://localhost:9901"

load:
	go run ./services/loadgen -addr localhost:8000 -n 100 -rate 5

logs:
	docker compose logs -f payments-api gateway-connector ledger

down:
	docker compose down -v
