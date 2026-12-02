# Build on the builder's own platform and cross-compile for the target.
ARG GO_IMAGE=golang:1.27@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5
FROM --platform=${BUILDPLATFORM} ${GO_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

WORKDIR /workspace

# Download modules in their own layer so source changes reuse it.
COPY go.mod go.sum ./
RUN go mod download

COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath \
    -ldflags "-s -w -X github.com/kslip-dev/kslip/cmd/controller/app.Version=${VERSION} -X github.com/kslip-dev/kslip/cmd/controller/app.Commit=${COMMIT} -X github.com/kslip-dev/kslip/cmd/controller/app.BuildDate=${BUILD_DATE}" \
    -o /kslip-controller ./cmd/controller

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

LABEL org.opencontainers.image.title="kslip-controller" \
      org.opencontainers.image.description="A Kubernetes control plane for teams of AI agents working together." \
      org.opencontainers.image.url="https://kslip.dev" \
      org.opencontainers.image.source="https://github.com/kslip-dev/kslip" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${BUILD_DATE}"

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /kslip-controller /kslip-controller
USER 65532:65532

ENTRYPOINT ["/kslip-controller"]
