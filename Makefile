APP      := api
BUF      := go run github.com/bufbuild/buf/cmd/buf@v1.76.0
INFRA    := mysql redis kafka kafka-ui elasticsearch kibana prometheus grafana

.PHONY: help tidy proto run build test vet infra up down logs clean

help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-8s\033[0m %s\n", $$1, $$2}'

tidy: ## go mod tidy
	go mod tidy

proto: ## Lint .proto files and regenerate api/gen (first run downloads buf)
	$(BUF) lint
	$(BUF) generate

run: ## Run the API locally (needs `make infra` first)
	go run ./cmd/api

build: ## Build binary to ./bin/api
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/$(APP) ./cmd/api

test: ## Run tests (the e2e tests need make infra)
	go test -race ./...

vet: ## go vet
	go vet ./...

infra: ## Start only the infrastructure (MySQL, Redis, Kafka, ES, Kibana, Prometheus, Grafana)
	docker compose up -d $(INFRA)

up: ## Start everything including the app container
	docker compose up -d --build

down: ## Stop everything
	docker compose down

logs: ## Tail app container logs
	docker compose logs -f app

clean: ## Stop everything and delete volumes
	docker compose down -v
	rm -rf bin
