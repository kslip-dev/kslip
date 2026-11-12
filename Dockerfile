# Build on the builder's own platform and cross-compile for the target.
ARG GO_IMAGE=golang:1.27
FROM --platform=${BUILDPLATFORM} ${GO_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace

# Download modules in their own layer so source changes reuse it.
COPY go.mod go.sum ./
RUN go mod download

COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath -o /out/ ./cmd/controller ./cmd/worker

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/controller /slipway-controller
COPY --from=builder /out/worker /slipway-worker
USER 65532:65532

ENTRYPOINT ["/slipway-controller"]
