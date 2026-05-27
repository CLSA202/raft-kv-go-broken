.PHONY: build run test cluster-up cluster-down fmt vet

BINARY=raft-kv

build:
	go build -o $(BINARY) ./cmd/node

run: build
	NODE_ID=node1 HTTP_ADDR=:8080 DATA_DIR=./data \
	PEERS="node1=http://localhost:8080" \
	./$(BINARY)

cluster-up:
	docker compose up --build -d

cluster-down:
	docker compose down -v

test:
	go test ./... -v -race -timeout 60s

fmt:
	gofmt -w .

vet:
	go vet ./...
