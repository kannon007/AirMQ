VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X main.Version=$(VERSION) -X main.Commit=$(COMMIT) -X main.BuildDate=$(BUILD_DATE)

.PHONY: all build test test-race vet bench docker clean

all: vet test build

build:
	@mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o bin/airmq ./cmd/broker

test:
	CGO_ENABLED=0 go test -count=1 ./...

test-race:
	CGO_ENABLED=1 go test -race -count=1 -timeout=300s ./...

vet:
	CGO_ENABLED=0 go vet ./...

bench:
	CGO_ENABLED=0 go test -run=^$$ -bench=. -benchmem ./...

docker:
	docker build \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t airmq:$(VERSION) .

clean:
	rm -rf bin dist coverage.out coverage.html
