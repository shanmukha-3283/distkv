GO ?= go
GOFMT ?= gofmt
BIN := build/distkv
BENCH_BIN := build/bench

.PHONY: build test lint run bench clean

build:
	$(GO) build -o $(BIN) ./cmd/distkv
	$(GO) build -o $(BENCH_BIN) ./cmd/bench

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

bench: build
	./$(BENCH_BIN) --nodes 3 --fsync always --n 3 --w 2 --r 2 --requests 2000 --concurrency 16 --read-ratio 0.5 --keys 2000 --value-bytes 256 --measure-recovery

clean:
	rm -rf build
