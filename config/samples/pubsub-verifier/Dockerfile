ARG GO_IMAGE=golang:1.27@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5
FROM ${GO_IMAGE}
COPY check.go.txt /verify/check.go
RUN go build -o /verify/check /verify/check.go && rm /verify/check.go
COPY run.sh consumer_contract_test.go.txt /verify/
USER 65532:65532
ENTRYPOINT ["/bin/sh", "/verify/run.sh"]
