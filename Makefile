.DEFAULT_GOAL := help
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: help build run test race cover fuzz bench lint vuln docker compose-up compose-down clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

build: ## Build bin/tollgate
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/tollgate ./cmd/tollgate

run: build ## Run with the example config
	./bin/tollgate -config examples/tollgate.yaml

test: ## Run all tests
	go test -count=1 ./...

race: ## Run all tests with the race detector (needs cgo)
	go test -race -count=1 -shuffle=on ./...

cover: ## Tests with an HTML coverage report
	go test -covermode=atomic -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

fuzz: ## Fuzz every target for FUZZTIME (default 60s)
	go test -run='^$$' -fuzz='^FuzzRedact$$' -fuzztime=$(or $(FUZZTIME),60s) ./internal/pipeline
	go test -run='^$$' -fuzz='^FuzzLuhnCards$$' -fuzztime=$(or $(FUZZTIME),60s) ./internal/pipeline
	go test -run='^$$' -fuzz='^FuzzDecodeOTLPJSON$$' -fuzztime=$(or $(FUZZTIME),60s) ./internal/otlpjson

bench: ## Run benchmarks on 1 and 4 cores
	go test -run='^$$' -bench=. -benchmem -cpu=1,4 ./internal/pipeline

lint: ## golangci-lint + gofmt + vet
	gofmt -l . | (! grep .)
	go vet ./...
	golangci-lint run

vuln: ## Scan dependencies for known vulnerabilities
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...

docker: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t tollgate:$(VERSION) .

compose-up: ## Start the demo stack (needs TOLLGATE_DEMO_TOKEN, TOLLGATE_ADMIN_TOKEN)
	docker compose -f deploy/docker-compose.yaml up --build -d

compose-down: ## Stop the demo stack
	docker compose -f deploy/docker-compose.yaml down -v

clean: ## Remove build outputs
	rm -rf bin coverage.out coverage.html
