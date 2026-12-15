# Builds the broker, sink, worker, chaos and bench binaries into a small
# image. The default entry point is the chaos harness; compose.yaml also runs
# the benchmark from it.
FROM golang:1.25 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

FROM alpine:3.20
COPY --from=build /out/ /app/
# A data directory the unprivileged user owns; a named volume mounted here
# inherits that ownership.
RUN mkdir /data && chown 65534:65534 /data
ENTRYPOINT ["/app/chaos", "-bin", "/app", "-out", "/out"]
