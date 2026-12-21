APP      := api
INFRA    := mysql redis neo4j kafka kafka-ui debezium debezium-init elasticsearch kibana prometheus grafana

.PHONY: help tidy run build test vet infra up down logs clean cdc-status cdc-register

help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-8s\033[0m %s\n", $$1, $$2}'

tidy: ## go mod tidy
	go mod tidy

run: ## Run the API locally (needs `make infra` first)
	go run ./cmd/api

build: ## Build binary to ./bin/api
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/$(APP) ./cmd/api

test: ## Run tests
	go test -race ./...

vet: ## go vet
	go vet ./...

infra: ## Start only the infrastructure (MySQL, Redis, Neo4j, Kafka, Debezium, ES, Kibana, Prometheus, Grafana)
	docker compose up -d $(INFRA)

up: ## Start everything including the app container
	docker compose up -d --build

down: ## Stop everything
	docker compose down

logs: ## Tail app container logs
	docker compose logs -f app

cdc-status: ## Show the Debezium MySQL connector status
	@curl -fsS localhost:8083/connectors/mysql-cdc/status; echo

cdc-register: ## (Re)create the CDC user and register deployments/debezium/mysql-connector.json
	docker compose up debezium-init

clean: ## Stop everything and delete volumes
	docker compose down -v
	rm -rf bin
