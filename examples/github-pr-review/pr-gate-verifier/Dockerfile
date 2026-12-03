ARG GO_IMAGE=golang:1.27@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5
FROM ${GO_IMAGE} AS builder
WORKDIR /src
COPY main.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /out/pr-gate ./main.go

FROM gcr.io/distroless/static-debian12:nonroot@sha256:20bc6c0bc4d625a22a8fde3e55f6515709b32055ef8fb9cfbddaa06d1760f838
COPY --from=builder /out/pr-gate /verify/pr-gate
USER 65532:65532
ENTRYPOINT ["/verify/pr-gate"]
