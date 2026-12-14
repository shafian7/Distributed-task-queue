# Builds the broker, sink, worker and chaos binaries into a small image whose
# entry point is the chaos harness. See compose.yaml.
FROM golang:1.25 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

FROM alpine:3.20
COPY --from=build /out/ /app/
ENTRYPOINT ["/app/chaos", "-bin", "/app", "-out", "/out"]
