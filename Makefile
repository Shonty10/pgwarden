.PHONY: build run test up down logs chaos

build:
	go build -o bin/pgwarden ./cmd/pgwarden

run: build
	./bin/pgwarden

test:
	go test ./...

up:
	docker compose -f deploy/docker-compose.yml up -d

down:
	docker compose -f deploy/docker-compose.yml down -v

logs:
	docker compose -f deploy/docker-compose.yml logs -f

chaos:
	go run ./test/chaos
