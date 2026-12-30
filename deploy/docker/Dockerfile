# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS builder
WORKDIR /src

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
RUN apk add --no-cache git ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/raftkv-server ./cmd/raftkv-server && \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/raftkv ./cmd/raftkv && \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/raftkv-bench ./cmd/raftkv-bench && \
    mkdir -p /out/data && chown 65532:65532 /out/data

FROM gcr.io/distroless/static:nonroot
COPY --from=builder /out/raftkv-server /usr/local/bin/raftkv-server
COPY --from=builder /out/raftkv /usr/local/bin/raftkv
COPY --from=builder /out/raftkv-bench /usr/local/bin/raftkv-bench
COPY --from=builder --chown=65532:65532 /out/data /var/lib/raftkv/data

USER nonroot:nonroot
EXPOSE 7001 8001 9001
ENTRYPOINT ["/usr/local/bin/raftkv-server"]
