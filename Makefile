DATABASE_URL ?= postgres://forkline:forkline@127.0.0.1:5432/forkline?sslmode=disable

.PHONY: build test vet fmt-check check up down run

build:
	go build -o bin/forkline ./cmd/forkline

test:
	go test -race ./...

vet:
	go vet ./...

fmt-check:
	@files=$$(gofmt -l .); if [ -n "$$files" ]; then echo "needs gofmt:"; echo "$$files"; exit 1; fi

check: fmt-check vet test

up:
	docker compose up -d --wait

down:
	docker compose down

run: build up
	FORKLINE_DATABASE_URL="$(DATABASE_URL)" ./bin/forkline
