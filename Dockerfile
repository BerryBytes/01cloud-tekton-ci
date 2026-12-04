# syntax=docker/dockerfile:experimental
FROM golang:1.27.4 AS base

WORKDIR /app
COPY go.* ./
RUN --mount=type=ssh go mod download
COPY . .
RUN --mount=type=ssh go mod tidy

FROM base AS lint
COPY --from=golangci/golangci-lint:v2.15.0 /usr/bin/golangci-lint /usr/bin/golangci-lint
RUN golangci-lint run --timeout 10m0s ./...

FROM base AS test
RUN go test -v -coverprofile=cover.out ./...
RUN go tool cover -func=cover.out

FROM base AS builder
RUN --mount=type=ssh CGO_ENABLED=0 GOOS=linux go build -o main .

FROM alpine:latest
WORKDIR /app
RUN touch .env
COPY --from=builder /app/main .
COPY --from=builder /app/data.sample ./data.sample
CMD ["./main"]
