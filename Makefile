.PHONY: run test race compose-up

run:
	go run ./cmd/api

test:
	go test ./...

race:
	go test -race ./...

compose-up:
	docker compose -f docker-compose.yml up -d