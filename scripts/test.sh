#!/bin/sh
# Run gofmt check, vet and race-enabled tests inside a Go container (no local Go needed).
set -eu
cd "$(dirname "$0")/.."
exec docker run --rm -v "$PWD":/src -w /src -v dtq-gocache:/root/.cache/go-build \
  golang:1.25 sh -c '
    unformatted=$(gofmt -l .)
    if [ -n "$unformatted" ]; then echo "gofmt needed on:"; echo "$unformatted"; exit 1; fi
    go vet ./... && go test -race -count=1 "$@" ./...' -- "$@"
