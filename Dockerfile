# syntax=docker/dockerfile:1
#
# Base images are pinned by digest for reproducible, tamper-evident builds;
# Dependabot keeps the digests current.

FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download && go mod verify
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -buildvcs=false \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/tollgate ./cmd/tollgate
# Writable directory for the optional disk queue, owned by the nonroot user.
RUN mkdir -p /out/var/lib/tollgate

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
LABEL org.opencontainers.image.title="tollgate" \
      org.opencontainers.image.description="OTLP trace gateway: tail sampling, PII redaction, backpressure" \
      org.opencontainers.image.source="https://github.com/raorupesh/tollgate" \
      org.opencontainers.image.licenses="MIT"
COPY --from=build /out/tollgate /usr/local/bin/tollgate
COPY --from=build --chown=65532:65532 /out/var/lib/tollgate /var/lib/tollgate
COPY examples/tollgate.yaml /etc/tollgate/tollgate.yaml
USER 65532:65532
EXPOSE 4317 4318 8888
VOLUME ["/var/lib/tollgate"]
ENTRYPOINT ["/usr/local/bin/tollgate"]
CMD ["-config", "/etc/tollgate/tollgate.yaml"]
