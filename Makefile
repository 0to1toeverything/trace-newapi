.PHONY: build test fmt up down logs health

IMAGE ?= trace-llm-proxy:local
DOCKER ?= docker

build:
	$(DOCKER) build -t $(IMAGE) .

test:
	$(DOCKER) run --rm -v $(PWD):/src -w /src golang:1.22-alpine go test ./...

fmt:
	$(DOCKER) run --rm -v $(PWD):/src -w /src golang:1.22-alpine gofmt -w main.go main_test.go

up:
	$(DOCKER) compose up -d --build

down:
	$(DOCKER) compose down

logs:
	$(DOCKER) compose logs -f trace-llm-proxy

health:
	curl --noproxy '*' -sS http://127.0.0.1:$${TRACE_PROXY_PORT:-45003}/_trace_proxy/health
