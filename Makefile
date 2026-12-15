GO ?= go
GOFMT ?= gofmt
BIN := build/distkv

.PHONY: build test lint run bench clean

build:
	$(GO) build -o $(BIN) ./cmd/distkv

test:
	$(GO) test -race -count=1 ./...

lint:
	@if ! out="$$($(GOFMT) -l .)"; then \
		exit 1; \
	fi; \
	if [ -n "$$out" ]; then \
		echo "gofmt needed:"; \
		echo "$$out"; \
		exit 1; \
	fi
	$(GO) vet ./...

run:
	$(GO) run ./cmd/distkv

# Placeholder until cmd/bench arrives in M8.
bench:
	$(GO) test -run '^$$' -bench . -benchmem ./...

clean:
	rm -rf build
