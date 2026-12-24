# Bases pinned by digest, the same as the yarilo image; dependabot moves them.
FROM golang:1.27.5-alpine3.25@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder

# A newer go.mod must fail the build, not fetch a toolchain.
ENV GOTOOLCHAIN=local
WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

# Tests stay out (.dockerignore).
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w -X main.version=${VERSION}" -trimpath -o yarilo-policyd .

# Named so CI can rebuild it without its layer cache: a cached apk upgrade
# keeps the packages of its first build until the base digest moves.
FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS runtime
# hadolint ignore=DL3018,DL3019
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates

WORKDIR /app
COPY --from=builder /build/yarilo-policyd .

USER 65534:65534
EXPOSE 12341/tcp 8081/tcp

# ENTRYPOINT, not CMD: the chart gives only args, which replace CMD.
ENTRYPOINT ["/app/yarilo-policyd"]
