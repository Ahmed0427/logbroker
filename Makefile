BIN_DIR := bin

.DEFAULT_GOAL := help

.PHONY: help gen check-gen build fmt vet lint-proto test race e2e bench check clean

help: 
	@grep -hE '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'

gen: ## regenerate pb/ from api/*.proto (tools pinned in go.mod, no protoc needed)
	@go tool buf generate

check-gen: gen ## fail if pb/ is out of date with the proto (for ci)
	@git diff --exit-code -- pb/ || \
		(echo "pb/ is stale: run 'make gen' and commit the result" && exit 1)

build: ## build broker and client into ./bin
	go build -o $(BIN_DIR)/ ./cmd/...

lint-proto: ## lint the proto file 
	go tool buf lint

test: ## run unit + in-process gRPC tests
	go test ./...

race: ## run tests with the race detector
	go test -race ./...

e2e: ## run end-to-end tests against the real binary 
	go test -tags e2e -count=1 ./e2e/

bench: ## run benchmarks
	go test -run '^$$' -bench . ./internal/...

fmt: ## format all .go files 
	gofmt -w .

vet: ## run go vet to for static analysis
	go vet ./...

check: check-gen vet race ## run all pre-commit checks

clean: ## remove build artifacts (./bin)
	rm -rf $(BIN_DIR)
