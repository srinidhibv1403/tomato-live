.PHONY: up down build test race lint simulate

up:        ## Start everything in Docker
	docker compose up --build -d
down:
	docker compose down
build:
	go build -o bin/ ./cmd/api ./cmd/worker
lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
	go vet ./...
test:      ## Needs TEST_DATABASE_URL and TEST_REDIS_URL
	go test ./...
race:
	go test -race ./...
simulate:  ## 100 riders, 300 orders, two minutes. URL=https://... for a deployment
	go run ./scripts/simulator.go -url $(or $(URL),http://localhost:8080)
