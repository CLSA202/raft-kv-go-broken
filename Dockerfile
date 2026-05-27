FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . .
RUN go build -o /raft-kv ./cmd/node

FROM alpine:3.19
RUN apk --no-cache add ca-certificates
COPY --from=builder /raft-kv /raft-kv
ENTRYPOINT ["/raft-kv"]
