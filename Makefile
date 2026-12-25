GO ?= go
PREFIX ?= /usr/local
DESTDIR ?=
BINDIR := $(DESTDIR)$(PREFIX)/bin
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: all build test check install clean

all: build

build:
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o rclone-proxy .

test:
	$(GO) test ./...

check:
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed for:"; gofmt -l .; exit 1; }
	$(GO) vet ./...
	$(GO) test -race ./...

install: build
	install -d $(BINDIR)
	install -m 0755 rclone-proxy $(BINDIR)/rclone-proxy
	ln -sf rclone-proxy $(BINDIR)/rclone-pin

clean:
	rm -f rclone-proxy
