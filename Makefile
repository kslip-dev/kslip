# Image the build targets produce and the chart installs.
IMAGE_REPOSITORY ?= slipway
IMAGE_TAG ?= dev
IMG ?= $(IMAGE_REPOSITORY):$(IMAGE_TAG)

# Platforms docker-buildx builds for.
PLATFORMS ?= linux/amd64,linux/arm64

# Tool used to build and push images.
CONTAINER_TOOL ?= docker

# Helm release name and namespace used by install and uninstall.
RELEASE ?= slipway
NAMESPACE ?= slipway-system

SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: fmt
fmt: golangci-lint ## Format Go code.
	"$(GOLANGCI_LINT)" fmt

.PHONY: lint
lint: golangci-lint ## Run the linters, including formatting checks.
	"$(GOLANGCI_LINT)" config verify
	"$(GOLANGCI_LINT)" run

.PHONY: lint-fix
lint-fix: golangci-lint ## Run the linters and apply their fixes.
	"$(GOLANGCI_LINT)" run --fix

# Packages `make test` runs, and extra arguments passed to `go test`.
TEST_PACKAGES ?= ./...
TEST_ARGS ?=

.PHONY: test
test: setup-envtest helm ## Run unit and integration tests.
	KUBEBUILDER_ASSETS="$$("$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" \
	HELM="$(HELM)" \
	go test $(TEST_PACKAGES) -coverprofile cover.out $(TEST_ARGS)

.PHONY: verify-mod
verify-mod: ## Check that go.mod and go.sum are tidy.
	go mod tidy -diff

.PHONY: verify-docs
verify-docs: ## Check documentation against the documentation standards.
	hack/verify-docs.sh

.PHONY: verify-chart
verify-chart: helm ## Lint the Helm chart.
	"$(HELM)" lint --strict charts/slipway

.PHONY: verify
verify: lint verify-mod verify-docs verify-chart test ## Run every check a change must pass.

##@ Build

.PHONY: build
build: ## Build the binaries into bin/.
	go build -o bin/slipway-controller ./cmd/controller

.PHONY: run
run: ## Run the controller manager against the cluster in the current kubeconfig.
	go run ./cmd/controller

.PHONY: docker-build
docker-build: ## Build the image for the local platform.
	$(CONTAINER_TOOL) build -t $(IMG) .

.PHONY: docker-push
docker-push: ## Push the image.
	$(CONTAINER_TOOL) push $(IMG)

.PHONY: docker-buildx
docker-buildx: ## Build the image for every platform in PLATFORMS and push it.
	$(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) -t $(IMG) .

.PHONY: build-installer
build-installer: helm ## Render the chart into dist/install.yaml.
	mkdir -p dist
	"$(HELM)" template $(RELEASE) charts/slipway --namespace $(NAMESPACE) \
		--set image.repository=$(IMAGE_REPOSITORY) --set image.tag=$(IMAGE_TAG) > dist/install.yaml

##@ Deployment

.PHONY: install
install: helm ## Install or upgrade the chart in the cluster in the current kubeconfig.
	"$(HELM)" upgrade --install $(RELEASE) charts/slipway --namespace $(NAMESPACE) --create-namespace \
		--set image.repository=$(IMAGE_REPOSITORY) --set image.tag=$(IMAGE_TAG)

.PHONY: uninstall
uninstall: helm ## Remove the chart from the cluster in the current kubeconfig.
	"$(HELM)" uninstall $(RELEASE) --namespace $(NAMESPACE)

##@ Dependencies

# Tools install into bin/, at the versions pinned here.
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint
ENVTEST ?= $(LOCALBIN)/setup-envtest
HELM ?= $(LOCALBIN)/helm

GOLANGCI_LINT_VERSION ?= v2.15.0
HELM_VERSION ?= v3.22.1
# setup-envtest tracks the controller-runtime release in go.mod, and the test
# control plane tracks the Kubernetes minor version of k8s.io/api.
ENVTEST_VERSION ?= $(shell go list -m -f '{{.Version}}' sigs.k8s.io/controller-runtime | sed -E 's/^v([0-9]+\.[0-9]+).*/release-\1/')
ENVTEST_K8S_VERSION ?= $(shell go list -m -f '{{.Version}}' k8s.io/api | sed -E 's/^v[0-9]+\.([0-9]+).*/1.\1/')

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Install golangci-lint into bin/.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))

.PHONY: envtest
envtest: $(ENVTEST) ## Install setup-envtest into bin/.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest ## Download the test control plane binaries into bin/.
	@"$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path >/dev/null

.PHONY: helm
helm: $(HELM) ## Install Helm into bin/.
$(HELM): $(LOCALBIN)
	$(call go-install-tool,$(HELM),helm.sh/helm/v3/cmd/helm,$(HELM_VERSION))

# go-install-tool installs a Go program at a pinned version and links it at a
# stable path, so a version bump replaces the binary.
# $1 - path of the binary
# $2 - package to install
# $3 - version of the package
define go-install-tool
@[ -f "$(1)-$(3)" ] && [ "$$(readlink -- "$(1)" 2>/dev/null)" = "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Installing $${package}" ;\
rm -f "$(1)" ;\
GOBIN="$(LOCALBIN)" go install $${package} ;\
mv "$(LOCALBIN)/$$(basename "$(1)")" "$(1)-$(3)" ;\
} ;\
ln -sf "$$(realpath "$(1)-$(3)")" "$(1)"
endef
