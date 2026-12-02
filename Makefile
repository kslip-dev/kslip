# Image the build targets produce and the chart installs.
IMAGE_REPOSITORY ?= ghcr.io/kslip-dev/kslip
IMAGE_TAG ?= dev
IMG ?= $(IMAGE_REPOSITORY):$(IMAGE_TAG)

# Build metadata embedded into the controller binary.
VERSION ?= $(IMAGE_TAG)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
VERSION_PKG := github.com/kslip-dev/kslip/cmd/controller/app
LDFLAGS := -s -w -X $(VERSION_PKG).Version=$(VERSION) -X $(VERSION_PKG).Commit=$(COMMIT) -X $(VERSION_PKG).BuildDate=$(BUILD_DATE)

# Platforms docker-buildx builds for.
PLATFORMS ?= linux/amd64,linux/arm64

# Tool used to build and push images.
CONTAINER_TOOL ?= docker

# Helm release name and namespace used by install and uninstall.
RELEASE ?= kslip
NAMESPACE ?= kslip-system

SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: generate
generate: controller-gen ## Generate DeepCopy implementations for the API types.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt" paths="./api/..."

.PHONY: manifests
manifests: controller-gen ## Generate the CRDs and the controller's RBAC rules, and copy them into the chart.
	"$(CONTROLLER_GEN)" crd rbac:roleName=kslip-controller paths="./api/...;./internal/..." \
		output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac
	mkdir -p charts/kslip/crds charts/kslip/files
	cp config/crd/bases/*.yaml charts/kslip/crds/
	cp config/rbac/role.yaml charts/kslip/files/controller-role.yaml

.PHONY: kagent-crds
kagent-crds: controller-gen ## Generate the kagent CRDs the integration tests install, from the kagent version in go.mod.
	"$(CONTROLLER_GEN)" crd paths="github.com/kagent-dev/kagent/go/api/v1alpha3" \
		output:crd:artifacts:config="$(KAGENT_CRDS)"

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
test: setup-envtest helm kagent-crds ## Run unit and integration tests.
	KUBEBUILDER_ASSETS="$$("$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" \
	KAGENT_CRDS="$(KAGENT_CRDS)" \
	HELM="$(HELM)" \
	go test $(TEST_PACKAGES) -coverprofile cover.out $(TEST_ARGS)

.PHONY: verify-mod
verify-mod: ## Check that go.mod and go.sum are tidy.
	go mod tidy -diff

.PHONY: verify-generated
verify-generated: controller-gen ## Check that generated code, CRDs, RBAC rules and their chart copies are current.
	hack/verify-generated.sh

.PHONY: verify-docs
verify-docs: ## Check documentation against the documentation standards.
	hack/verify-docs.sh

.PHONY: verify-boilerplate
verify-boilerplate: ## Check that every Go source file and shell script carries the Apache 2.0 header.
	hack/verify-boilerplate.sh

.PHONY: verify-licenses
verify-licenses: ## Check that every compiled Go dependency uses an approved permissive license.
	hack/verify-licenses.sh

.PHONY: verify-chart
verify-chart: helm ## Lint the Helm chart.
	"$(HELM)" lint --strict charts/kslip

.PHONY: verify
verify: lint verify-mod verify-generated verify-boilerplate verify-licenses verify-docs verify-chart test ## Run every check a change must pass.

.PHONY: vulncheck
vulncheck: build govulncheck ## Scan the compiled controller binary for known vulnerabilities.
	"$(GOVULNCHECK)" -mode=binary bin/kslip-controller

##@ Build

.PHONY: build
build: ## Build the controller binary into bin/.
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/kslip-controller ./cmd/controller

# Arguments `make run` passes to the controller manager.
ARGS ?=

.PHONY: run
run: ## Run the controller manager against the cluster in the current kubeconfig.
	go run ./cmd/controller $(ARGS)

.PHONY: docker-build
docker-build: ## Build the image for the local platform.
	$(CONTAINER_TOOL) build \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t $(IMG) .

.PHONY: test-image
test-image: docker-build ## Check the kslip and Git binaries in the image.
	$(CONTAINER_TOOL) run --rm $(IMG) --version
	$(CONTAINER_TOOL) run --rm $(IMG) --metrics-bind-address=0 --help
	$(CONTAINER_TOOL) run --rm --entrypoint git $(IMG) --version

.PHONY: docker-push
docker-push: ## Push the image.
	$(CONTAINER_TOOL) push $(IMG)

.PHONY: docker-buildx
docker-buildx: ## Build the image for every platform in PLATFORMS and push it.
	$(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t $(IMG) .

.PHONY: build-installer
build-installer: helm ## Render the chart into dist/install.yaml.
	mkdir -p dist
	"$(HELM)" template $(RELEASE) charts/kslip --namespace $(NAMESPACE) --include-crds --kube-version 1.32.0 \
		--set image.repository=$(IMAGE_REPOSITORY) --set image.tag=$(IMAGE_TAG) > dist/install.yaml

##@ Deployment

.PHONY: install
install: helm ## Install or upgrade the chart in the cluster in the current kubeconfig.
	"$(HELM)" upgrade --install $(RELEASE) charts/kslip --namespace $(NAMESPACE) --create-namespace \
		--set image.repository=$(IMAGE_REPOSITORY) --set image.tag=$(IMAGE_TAG)

.PHONY: uninstall
uninstall: helm ## Remove the chart from the cluster in the current kubeconfig.
	"$(HELM)" uninstall $(RELEASE) --namespace $(NAMESPACE)

##@ End-to-end

# The kind cluster the end-to-end tests run in, its kubeconfig, and the image
# built for it.
KIND_CLUSTER ?= kslip-e2e
KIND_NODE_IMAGE ?= kindest/node:v1.35.0
E2E_KUBECONFIG ?= $(LOCALBIN)/e2e.kubeconfig
E2E_IMG ?= kslip:e2e

.PHONY: e2e-up
e2e-up: kind helm kagent-cli ## Create the end-to-end cluster and install its components.
	KIND="$(KIND)" HELM="$(HELM)" KAGENT="$(KAGENT)" CONTAINER_TOOL="$(CONTAINER_TOOL)" \
	KIND_CLUSTER="$(KIND_CLUSTER)" KIND_NODE_IMAGE="$(KIND_NODE_IMAGE)" \
	KUBECONFIG="$(E2E_KUBECONFIG)" IMG="$(E2E_IMG)" \
	hack/e2e/up.sh

.PHONY: test-e2e
test-e2e: ## Run the end-to-end tests against the cluster e2e-up created.
	KUBECONFIG="$(E2E_KUBECONFIG)" go test -tags e2e ./test/e2e/... -count=1 -timeout 45m -v

.PHONY: e2e-diagnose
e2e-diagnose: ## Print the state of the end-to-end cluster.
	KUBECONFIG="$(E2E_KUBECONFIG)" hack/e2e/diagnose.sh

.PHONY: e2e-down
e2e-down: kind ## Delete the end-to-end cluster.
	"$(KIND)" delete cluster --name "$(KIND_CLUSTER)"

##@ Dependencies

# Tools install into bin/, at the versions pinned here.
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
HELM ?= $(LOCALBIN)/helm
GOVULNCHECK ?= $(LOCALBIN)/govulncheck

# Where the kagent CRDs used by the integration tests are generated.
KAGENT_CRDS ?= $(LOCALBIN)/crds/kagent

KIND ?= $(LOCALBIN)/kind
KAGENT ?= $(LOCALBIN)/kagent

GOLANGCI_LINT_VERSION ?= v2.15.0
CONTROLLER_TOOLS_VERSION ?= v0.23.0
HELM_VERSION ?= v3.22.1
KIND_VERSION ?= v0.33.0
GOVULNCHECK_VERSION ?= v1.10.0
# The kagent release the end-to-end cluster installs is the one go.mod pins:
# kagent publishes its charts and images for a commit as 0.0.0-alpha.g<commit>.
KAGENT_VERSION ?= $(shell go list -m -f '{{.Version}}' github.com/kagent-dev/kagent/go | sed -E 's/^v0\.0\.0-[0-9]{14}-([0-9a-f]{12})$$/0.0.0-alpha.g\1/')
# setup-envtest tracks the controller-runtime release in go.mod, and the test
# control plane tracks the Kubernetes minor version of k8s.io/api.
ENVTEST_VERSION ?= $(shell go list -m -f '{{.Version}}' sigs.k8s.io/controller-runtime | sed -E 's/^v([0-9]+\.[0-9]+).*/release-\1/')
ENVTEST_K8S_VERSION ?= $(shell go list -m -f '{{.Version}}' k8s.io/api | sed -E 's/^v[0-9]+\.([0-9]+).*/1.\1/')

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Install golangci-lint into bin/.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Install controller-gen into bin/.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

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

.PHONY: govulncheck
govulncheck: $(GOVULNCHECK) ## Install govulncheck into bin/.
$(GOVULNCHECK): $(LOCALBIN)
	$(call go-install-tool,$(GOVULNCHECK),golang.org/x/vuln/cmd/govulncheck,$(GOVULNCHECK_VERSION))

.PHONY: kind
kind: $(KIND) ## Install kind into bin/.
$(KIND): $(LOCALBIN)
	$(call go-install-tool,$(KIND),sigs.k8s.io/kind,$(KIND_VERSION))

.PHONY: kagent-cli
kagent-cli: $(LOCALBIN) ## Build the kagent CLI into bin/, from the kagent version in go.mod.
	hack/build-kagent-cli.sh "$(KAGENT)" "$(KAGENT_VERSION)"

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
