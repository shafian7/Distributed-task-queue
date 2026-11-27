#!/bin/sh
# Run vet + race-enabled tests inside a Go container (no local Go needed).
set -eu
cd "$(dirname "$0")/.."
exec docker run --rm -v "$PWD":/src -w /src -v dtq-gocache:/root/.cache/go-build \
  golang:1.25 sh -c 'test -z "$(gofmt -l .)" && go vet ./... && go test -race -count=1 "$@" ./...' -- "$@"
