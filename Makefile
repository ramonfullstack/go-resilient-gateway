.PHONY: test cover lint run upstream demo compose

test:
	go test -race -count=1 ./...

cover:
	go test -count=1 -coverprofile=coverage.out ./... && go tool cover -func=coverage.out | tail -1

lint:
	test -z "$$(gofmt -l .)" && go vet ./...

upstream:
	go run ./cmd/flaky-upstream

run:
	UPSTREAM_URL=http://localhost:9090 go run ./cmd/gateway

demo:
	go run ./cmd/demo-server

compose:
	docker compose up --build
