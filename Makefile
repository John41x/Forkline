.PHONY: build test vet fmt-check check run

build:
	go build -o bin/forkline ./cmd/forkline

test:
	go test -race ./...

vet:
	go vet ./...

fmt-check:
	@files=$$(gofmt -l .); if [ -n "$$files" ]; then echo "needs gofmt:"; echo "$$files"; exit 1; fi

check: fmt-check vet test

run: build
	./bin/forkline
