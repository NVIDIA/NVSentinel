# Main Makefile for nvsentinel project
# Coordinates between multiple sub-Makefiles organized by functionality

# Go binary and tools
GO := go
GOLANGCI_LINT := golangci-lint
GOTESTSUM := gotestsum
GOCOVER_COBERTURA := gocover-cobertura
ENVTEST := setup-envtest

# Variables
GOPATH ?= $(shell go env GOPATH)
GO_CACHE_DIR ?= $(shell go env GOCACHE)

# Load tool versions from .versions.yaml (single source of truth)
# Requires yq to be installed: brew install yq (macOS) or see https://github.com/mikefarah/yq
YQ := $(shell command -v yq 2> /dev/null)

ifndef YQ
$(error yq is required but not found. Install it with: brew install yq (macOS) or see https://github.com/mikefarah/yq)
endif

# Load versions from .versions.yaml
ADDLICENSE_VERSION := $(shell $(YQ) '.linting.addlicense' .versions.yaml)
BLACK_VERSION := $(shell $(YQ) '.linting.black' .versions.yaml)
DEADCODE_VERSION := $(shell $(YQ) '.go_tools.deadcode' .versions.yaml)
DOCKER_BUILDX_VERSION := $(shell $(YQ) '.container_tools.docker_buildx' .versions.yaml)
GO_VERSION := $(shell $(YQ) '.languages.go' .versions.yaml)
GO_LICENSES_VERSION := $(shell $(YQ) '.go_tools.go_licenses' .versions.yaml)
GOCOVER_COBERTURA_VERSION := $(shell $(YQ) '.go_tools.gocover_cobertura' .versions.yaml)
GOLANGCI_LINT_VERSION := $(shell $(YQ) '.go_tools.golangci_lint' .versions.yaml)
GOTESTSUM_VERSION := $(shell $(YQ) '.go_tools.gotestsum' .versions.yaml)
GRPCIO_TOOLS_VERSION := $(shell $(YQ) '.protobuf.grpcio_tools' .versions.yaml)
KO_VERSION := $(shell $(YQ) '.container_tools.ko' .versions.yaml)
POETRY_VERSION := $(shell $(YQ) '.build_tools.poetry' .versions.yaml)
PROTOBUF_VERSION := $(shell $(YQ) '.protobuf.protobuf' .versions.yaml)
PROTOC_GEN_GO_GRPC_VERSION := $(shell $(YQ) '.protobuf.protoc_gen_go_grpc' .versions.yaml)
PROTOC_GEN_GO_VERSION := $(shell $(YQ) '.protobuf.protoc_gen_go' .versions.yaml)
PYTHON_VERSION := $(shell $(YQ) '.languages.python' .versions.yaml)
SHELLCHECK_VERSION := $(shell $(YQ) '.linting.shellcheck' .versions.yaml)

# Go modules with specific patterns from CI
GO_MODULES := \
	api \
	health-monitors/syslog-health-monitor \
	health-monitors/csp-health-monitor \
	health-monitors/kubernetes-object-monitor \
	health-monitors/nvcre-certification-monitor \
	health-monitors/nic-health-monitor \
	health-monitors/nvhv-health-monitor \
	platform-connectors \
	health-events-analyzer \
	fault-quarantine \
	labeler \
	nvidia-labeler \
	node-drainer \
	fault-remediation \
	janitor \
	lifecycle-manager \
	metadata-collector \
	pod-device-mapper \
	event-exporter \
	store-client \
	commons


# Python modules
PYTHON_MODULES := \
	health-monitors/gpu-health-monitor

# Container-only modules
CONTAINER_MODULES := \
	log-collector \
    gpu-reset

# Special modules requiring private repo access
PRIVATE_MODULES := \
	health-monitors/csp-health-monitor \
	health-events-analyzer \
	fault-quarantine \
	labeler \
	node-drainer \
	fault-remediation \
	janitor

# Modules requiring kubebuilder for tests
KUBEBUILDER_MODULES := \
	node-drainer \
	fault-remediation \
	lifecycle-manager

# Default target
.PHONY: all
all: lint-test-all ## Run lint-test-all (default target)

# Show loaded tool versions
.PHONY: show-versions
show-versions: ## Display all tool versions loaded from .versions.yaml
ifndef YQ
	@echo "⚠️  ERROR: yq is required to display versions"
	@echo "   Install yq for version management:"
	@echo "   macOS:  brew install yq"
	@echo "   Linux:  See https://github.com/mikefarah/yq"
	@exit 1
else
	@echo "=== Tool Versions (from .versions.yaml) ==="
	@echo ""
	@$(YQ) eval '.languages | to_entries | .[] | "  " + .key + ": " + .value' .versions.yaml | \
		(echo "Languages:" && cat)
	@echo ""
	@$(YQ) eval '.build_tools | to_entries | .[] | "  " + .key + ": " + .value' .versions.yaml | \
		(echo "Build Tools:" && cat)
	@echo ""
	@$(YQ) eval '.go_tools | to_entries | .[] | "  " + .key + ": " + .value' .versions.yaml | \
		(echo "Go Tools:" && cat)
	@echo ""
	@$(YQ) eval '.protobuf | to_entries | .[] | "  " + .key + ": " + .value' .versions.yaml | \
		(echo "Protocol Buffers:" && cat)
	@echo ""
	@$(YQ) eval '.linting | to_entries | .[] | "  " + .key + ": " + .value' .versions.yaml | \
		(echo "Linting:" && cat)
	@echo ""
	@$(YQ) eval '.container_tools | to_entries | .[] | "  " + .key + ": " + .value' .versions.yaml | \
		(echo "Container Tools:" && cat)
	@echo ""
	@$(YQ) eval '.testing_tools | to_entries | .[] | "  " + .key + ": " + .value' .versions.yaml | \
		(echo "Testing & E2E Tools:" && cat)
	@echo ""
	@echo "==========================================="
endif

# Setup development environment
.PHONY: dev-env-setup
dev-env-setup: ## Setup complete development environment (installs all required tools). Use AUTO_MODE=true to skip prompts
	@echo "Setting up NVSentinel development environment..."
	@AUTO_MODE=$(AUTO_MODE) bash scripts/setup-dev-env.sh

# Install lint tools
.PHONY: install-lint-tools
install-lint-tools: install-golangci-lint install-gotestsum install-gocover-cobertura install-deadcode install-go-licenses ## Install all lint tools (golangci-lint, gotestsum, gocover-cobertura, deadcode, go-licenses)
	@echo "All lint tools installed successfully"
	@echo ""
	@echo "=== Installed Tool Versions and Locations ==="
	@echo "Go: $$(go version)"
	@echo "    Location: $$(which go)"
	@if command -v golangci-lint >/dev/null 2>&1; then \
		echo "golangci-lint: $$(golangci-lint version 2>/dev/null | head -1)"; \
		echo "    Location: $$(which golangci-lint)"; \
	else \
		echo "golangci-lint: not found"; \
	fi
	@if command -v gotestsum >/dev/null 2>&1; then \
		echo "gotestsum: $$(gotestsum --version 2>/dev/null || echo 'version command not available')"; \
		echo "    Location: $$(which gotestsum)"; \
	else \
		echo "gotestsum: not found"; \
	fi
	@if command -v gocover-cobertura >/dev/null 2>&1; then \
		echo "gocover-cobertura: installed (no version command available)"; \
		echo "    Location: $$(which gocover-cobertura)"; \
	else \
		echo "gocover-cobertura: not found"; \
	fi
	@if command -v deadcode >/dev/null 2>&1; then \
		echo "deadcode: installed (no version command available)"; \
		echo "    Location: $$(which deadcode)"; \
	else \
		echo "deadcode: not found"; \
	fi
	@echo "=============================================="

# Install golangci-lint
.PHONY: install-golangci-lint
install-golangci-lint:
	@echo "Installing golangci-lint $(GOLANGCI_LINT_VERSION)..."
	@if command -v golangci-lint >/dev/null 2>&1; then \
		current_version=$$(golangci-lint version --short 2>/dev/null || echo "unknown"); \
		if [ "v$$current_version" = "$(GOLANGCI_LINT_VERSION)" ]; then \
			echo "golangci-lint $(GOLANGCI_LINT_VERSION) is already installed at $$(which golangci-lint)"; \
		else \
			existing_path=$$(which golangci-lint); \
			install_dir=$$(dirname "$$existing_path"); \
			echo "Current version: $$current_version at $$existing_path, installing $(GOLANGCI_LINT_VERSION) to $$install_dir..."; \
			curl -sSfL https://golangci-lint.run/install.sh | sh -s -- -b "$$install_dir" $(GOLANGCI_LINT_VERSION); \
		fi; \
	else \
		echo "golangci-lint not found, installing $(GOLANGCI_LINT_VERSION) to $(GOPATH)/bin..."; \
		curl -sSfL https://golangci-lint.run/install.sh | sh -s -- -b $(GOPATH)/bin $(GOLANGCI_LINT_VERSION); \
	fi
	@echo "golangci-lint installation complete"

# Install gotestsum
.PHONY: install-gotestsum
install-gotestsum:
	@echo "Installing gotestsum..."
	@if ! command -v gotestsum >/dev/null 2>&1; then \
		echo "gotestsum not found, installing..."; \
		$(GO) install gotest.tools/gotestsum@$(GOTESTSUM_VERSION); \
	else \
		echo "gotestsum is already installed"; \
	fi

# Install gocover-cobertura
.PHONY: install-gocover-cobertura
install-gocover-cobertura:
	@echo "Installing gocover-cobertura..."
	@if ! command -v gocover-cobertura >/dev/null 2>&1; then \
		echo "gocover-cobertura not found, installing..."; \
		$(GO) install github.com/boumenot/gocover-cobertura@$(GOCOVER_COBERTURA_VERSION); \
	else \
		echo "gocover-cobertura is already installed"; \
	fi

# Install deadcode
.PHONY: install-deadcode
install-deadcode:
	@echo "Installing deadcode..."
	@if ! command -v deadcode >/dev/null 2>&1; then \
		echo "deadcode not found, installing..."; \
		$(GO) install golang.org/x/tools/cmd/deadcode@$(DEADCODE_VERSION); \
	else \
		echo "deadcode is already installed"; \
	fi

# Install go-licenses
.PHONY: install-go-licenses
install-go-licenses:
	@echo "Installing go-licenses..."
	@if ! command -v go-licenses >/dev/null 2>&1; then \
		echo "go-licenses not found, installing..."; \
		$(GO) install github.com/google/go-licenses/v2@$(GO_LICENSES_VERSION); \
	else \
		echo "go-licenses is already installed"; \
	fi

# Install Go $(GO_VERSION) for CI environments (Linux and macOS, amd64 and arm64)
.PHONY: install-go-ci
install-go-ci: ## Install Go $(GO_VERSION) for CI environments (Linux/macOS, amd64/arm64)
	@echo "Installing Go $(GO_VERSION) for CI..."
	@# Detect platform and architecture
	@OS=$$(uname -s | tr '[:upper:]' '[:lower:]'); \
	ARCH=$$(uname -m); \
	case "$$ARCH" in \
		x86_64) ARCH=amd64 ;; \
		aarch64|arm64) ARCH=arm64 ;; \
		*) echo "Unsupported architecture: $$ARCH" && exit 1 ;; \
	esac; \
	echo "Detected platform: $$OS-$$ARCH"; \
	\
	if command -v go >/dev/null 2>&1; then \
		current_version=$$(go version | grep -o 'go[0-9]\+\.[0-9]\+\.[0-9]\+' | sed 's/go//'); \
		if [ "$$current_version" = "$(GO_VERSION)" ]; then \
			echo "Go $(GO_VERSION) is already installed"; \
			echo "Location: $$(which go)"; \
			go version; \
			exit 0; \
		else \
			echo "Current Go version: $$current_version, installing $(GO_VERSION)..."; \
		fi; \
	else \
		echo "Go not found, installing $(GO_VERSION)..."; \
	fi; \
	\
	GO_TARBALL="go$(GO_VERSION).$$OS-$$ARCH.tar.gz"; \
	GO_URL="https://go.dev/dl/$$GO_TARBALL"; \
	echo "Downloading $$GO_URL..."; \
	\
	if command -v curl >/dev/null 2>&1; then \
		if ! curl -fsSL "$$GO_URL" -o "$$GO_TARBALL"; then \
			echo "Failed to download Go tarball from $$GO_URL"; \
			exit 1; \
		fi; \
	elif command -v wget >/dev/null 2>&1; then \
		if ! wget --show-progress "$$GO_URL"; then \
			echo "Failed to download Go tarball from $$GO_URL"; \
			exit 1; \
		fi; \
	else \
		echo "Neither curl nor wget found. Please install one of them."; \
		exit 1; \
	fi; \
	\
	echo "Extracting Go $(GO_VERSION)..."; \
	if [ "$$OS" = "darwin" ]; then \
		rm -rf /usr/local/go 2>/dev/null || true; \
		tar -C /usr/local -xzf "$$GO_TARBALL"; \
		echo "Go $(GO_VERSION) installed to /usr/local/go"; \
		echo "Add /usr/local/go/bin to your PATH if not already present"; \
	else \
		rm -rf /usr/local/go 2>/dev/null || true; \
		tar -C /usr/local -xzf "$$GO_TARBALL"; \
		echo "Go $(GO_VERSION) installed to /usr/local/go"; \
		echo "Add /usr/local/go/bin to your PATH if not already present"; \
	fi; \
	\
	rm -f "$$GO_TARBALL"; \
	echo "Installation complete"; \
	\
	if [ -x /usr/local/go/bin/go ]; then \
		echo "Installed Go version: $$(/usr/local/go/bin/go version)"; \
		echo "Location: /usr/local/go/bin/go"; \
	else \
		echo "Warning: Go binary not found at expected location /usr/local/go/bin/go"; \
	fi

# Lint and test all modules (delegates to sub-Makefiles)
.PHONY: lint-test-all
lint-test-all: protos-lint license-headers-lint dependency-licenses-lint gomod-lint renovate-lint openvex-lint dead-code-lint health-monitors-lint-test-all go-lint-test-all python-lint-test-all kubernetes-distro-lint log-collector-lint gpu-reset-lint ## Lint and test all modules

# Health monitors lint-test (delegate to health-monitors/Makefile)
.PHONY: health-monitors-lint-test-all
health-monitors-lint-test-all:
	@echo "Running lint and tests for all health monitors..."
	$(MAKE) -C health-monitors lint-test-all

# Generate protobuf files
.PHONY: protos-generate
protos-generate: vendor-proto protos-clean ## Ensure vendor dir, then generate protobuf files from .proto sources
	@echo "Generating protobuf files in data-models (Go) and gpu-health-monitor (Python)..."
	@echo "=== Tool Versions ==="
	@echo "Go: $$(go version)"
	@echo "protoc: $$(protoc --version)"
	@echo "protoc-gen-go: $$(protoc-gen-go --version)"
	@echo "protoc-gen-go-grpc: $$(protoc-gen-go-grpc --version)"
	@if command -v python3 >/dev/null 2>&1; then \
		grpcio_tools_version=$$(python3 -c "import importlib.metadata; print('grpcio-tools', importlib.metadata.version('grpcio-tools'))" 2>/dev/null || echo "grpcio-tools: not installed"); \
		echo "$$grpcio_tools_version"; \
	fi
	@if command -v black >/dev/null 2>&1; then \
		black_version=$$(black --version 2>/dev/null | head -1 || echo "black: not available"); \
		echo "$$black_version"; \
	else \
		echo "black: not found"; \
	fi
	@echo "========================"
	# Generate Go protobuf files in data-models (shared by all Go modules)
	$(MAKE) -C data-models protos-generate
	# Generate Go protobuf files in api
	$(MAKE) -C api protos-generate
	# Generate Python protobuf files for gpu-health-monitor
	$(MAKE) -C health-monitors/gpu-health-monitor protos-generate
	# Generate Python protobuf files for dcgm-diag preflight check
	$(MAKE) -C preflight-checks/dcgm-diag protos-generate
	# Generate Python protobuf files for nccl-allreduce preflight check
	$(MAKE) -C preflight-checks/nccl-allreduce protos-generate

# Check protobuf files
.PHONY: protos-lint
protos-lint: protos-generate ## Generate and check protobuf files are up to date
	@echo "Checking protobuf files..."
	git status --porcelain --untracked-files=no
	git --no-pager diff
	@echo "Checking if protobuf files are up to date..."
	test -z "$$(git status --porcelain --untracked-files=no)"


# Clean generated protobuf files
.PHONY: protos-clean
protos-clean: ## Remove all generated protobuf files
	@echo "Cleaning generated protobuf files..."
	@echo "Removing Go protobuf files (.pb.go)..."
	find . -name "*.pb.go" -type f -delete
	@echo "Removing Python protobuf files (*_pb2.py, *_pb2_grpc.py, *_pb2.pyi)..."
	find . \( -name "*_pb2.py" -o -name "*_pb2_grpc.py" -o -name "*_pb2.pyi" \) -type f -delete
	@echo "All generated protobuf files have been removed."

# Ensure vendor directory and proto dependencies are present before generating protobufs
.PHONY: vendor-proto
vendor-proto:
	$(MAKE) -C data-models vendor-proto

# Check license headers
.PHONY: license-headers-lint
license-headers-lint: ## Check license headers in source files
	@echo "Checking license headers..."
	addlicense -f .github/headers/LICENSE -check \
		-ignore '.venv/**' \
		-ignore '**/__pycache__/**' \
		-ignore '**/.venv/**' \
		-ignore '**/site-packages/**' \
		-ignore '*/.venv/**' \
		-ignore '**/.idea/**' \
		-ignore '**/*.csv' \
		-ignore '**/*.pyc' \
		-ignore '**/*.txt' \
		-ignore '**/*.xml' \
		-ignore '**/*.yaml' \
		-ignore '**/*.toml' \
		-ignore '**/*lock.hcl' \
		-ignore '**/*pb2*' \
		-ignore '**/vendor/**' \
		.

# Check the licenses of the core modules' third-party Go dependencies
.PHONY: dependency-licenses-lint
dependency-licenses-lint: ## Fail on a core module dependency whose license is not allowed by .dependency-licenses.yaml
	@echo "Checking dependency licenses of the core modules..."
	./scripts/check-dependency-licenses.sh

# Check go.mod files for proper replace directives
.PHONY: gomod-lint
gomod-lint: ## Validate go.mod files for local module replace directives
	@echo "Validating go.mod files for local module replace directives..."
	./scripts/validate-gomod.sh

# Check the .versions.yaml annotations and .github/renovate.json5 (needs Docker)
.PHONY: renovate-lint
renovate-lint: ## Validate the Renovate configuration and .versions.yaml annotations
	./scripts/validate-renovate.sh

# Check .openvex.json. publish.yml attests it to every image, so a syntax error fails every publish.
.PHONY: openvex-lint
openvex-lint: ## Check that .openvex.json is valid JSON with a statements array
	jq -e '.statements | type == "array"' .openvex.json > /dev/null

# Check all Go modules for dead code
.PHONY: dead-code-lint
dead-code-lint: ## Fail on Go functions no binary or test reaches, and on unused code including test files
	@echo "Checking Go modules for dead code..."
	./scripts/check-dead-code.sh

# Sync dependencies across all go modules using Go workspace
.PHONY: dependencies-sync
dependencies-sync: dependencies-update go-mod-tidy-all ## Sync dependencies across all Go modules using workspace
	@echo "go.mod and go.sum updated and synced successfully across all go modules"

# Update dependencies across all go modules using Go workspace
.PHONY: dependencies-update
dependencies-update:
	@echo "Updating dependencies across all Go modules..."
	rm go.work >/dev/null 2>&1 || true
	find . -name "go.mod" | awk -F/go.mod '{print $$1}' | xargs go work init
	go work sync
	rm go.work go.work.sum >/dev/null 2>&1 || true
	@echo "Dependencies updated successfully"

# Sync dependencies and lint to ensure no files were modified
.PHONY: dependencies-sync-lint
dependencies-sync-lint: dependencies-sync ## Sync dependencies and verify no files were modified
	@echo "Checking if dependency sync modified any files..."
	git status --porcelain --untracked-files=no
	git --no-pager diff
	@echo "Verifying that dependency sync didn't modify any files..."
	test -z "$$(git status --porcelain --untracked-files=no)"

# Run go mod tidy in all directories with go.mod files
.PHONY: go-mod-tidy-all
go-mod-tidy-all: ## Run go mod tidy in all directories with go.mod files
	@echo "Running go mod tidy in all directories with go.mod files..."
	@find . -name "go.mod" -type f | while read -r gomod_file; do \
		dir=$$(dirname "$$gomod_file"); \
		echo "Running go mod tidy in $$dir..."; \
		(cd "$$dir" && go mod tidy) || exit 1; \
	done
	@echo "go mod tidy completed in all modules"

# Lint and test non-health-monitor Go modules
.PHONY: go-lint-test-all
go-lint-test-all:
	@echo "Running lint and tests for non-health-monitor Go modules..."
	@for module in $(shell echo "$(GO_MODULES)" | tr ' ' '\n' | grep -v health-monitors); do \
		echo "Processing $$module..."; \
		$(MAKE) lint-test-$$module || exit 1; \
	done

# Lint and test non-health-monitor Python modules
.PHONY: python-lint-test-all
python-lint-test-all:
	@echo "Running lint and tests for non-health-monitor Python modules..."
	@for module in $(shell echo "$(PYTHON_MODULES)" | tr ' ' '\n' | grep -v health-monitors); do \
		echo "Processing $$module..."; \
		$(MAKE) lint-test-$$module || exit 1; \
	done

# Individual non-health-monitor Go module lint-test targets
.PHONY: lint-test-api
lint-test-api:
	@echo "Linting and testing api (using standardized Makefile)..."
	$(MAKE) -C api lint-test

.PHONY: lint-test-platform-connectors
lint-test-platform-connectors:
	@echo "Linting and testing platform-connectors (using standardized Makefile)..."
	$(MAKE) -C platform-connectors lint-test

.PHONY: lint-test-health-events-analyzer
lint-test-health-events-analyzer:
	@echo "Linting and testing health-events-analyzer (using standardized Makefile)..."
	$(MAKE) -C health-events-analyzer lint-test

.PHONY: lint-test-fault-quarantine
lint-test-fault-quarantine:
	@echo "Linting and testing fault-quarantine (using standardized Makefile)..."
	$(MAKE) -C fault-quarantine lint-test

.PHONY: lint-test-labeler
lint-test-labeler:
	@echo "Linting and testing labeler (using standardized Makefile)..."
	$(MAKE) -C labeler lint-test

.PHONY: lint-test-node-drainer
lint-test-node-drainer:
	@echo "Linting and testing node-drainer (using standardized Makefile)..."
	$(MAKE) -C node-drainer lint-test

.PHONY: lint-test-fault-remediation
lint-test-fault-remediation:
	@echo "Linting and testing fault-remediation (using standardized Makefile)..."
	$(MAKE) -C fault-remediation lint-test

.PHONY: lint-test-janitor
lint-test-janitor:
	@echo "Linting and testing janitor (using standardized Makefile)..."
	$(MAKE) -C janitor lint-test

.PHONY: lint-test-lifecycle-manager
lint-test-lifecycle-manager:
	@echo "Linting and testing lifecycle-manager (using standardized Makefile)..."
	$(MAKE) -C lifecycle-manager lint-test

.PHONY: lint-test-store-client
lint-test-store-client:
	@echo "Linting and testing store-client..."
	$(MAKE) -C store-client lint-test

.PHONY: lint-test-commons
lint-test-commons:
	@echo "Linting and testing commons..."
	$(MAKE) -C commons lint-test

.PHONY: lint-test-metadata-collector
lint-test-metadata-collector:
	@echo "Linting and testing metadata-collector..."
	$(MAKE) -C metadata-collector lint-test

.PHONY: lint-test-nvidia-labeler
lint-test-nvidia-labeler:
	@echo "Linting and testing nvidia-labeler..."
	$(MAKE) -C nvidia-labeler lint-test

.PHONY: lint-test-pod-device-mapper
lint-test-pod-device-mapper:
	@echo "Linting and testing pod-device-mapper..."
	$(MAKE) -C pod-device-mapper lint-test

.PHONY: lint-test-event-exporter
lint-test-event-exporter:
	@echo "Linting and testing event-exporter..."
	$(MAKE) -C event-exporter lint-test

# Python module lint-test targets (non-health-monitors)
# Currently no non-health-monitor Python modules

# Kubernetes distro lint (delegate to distros/kubernetes/Makefile)
.PHONY: kubernetes-distro-lint
kubernetes-distro-lint:
	@echo "Linting Kubernetes distribution..."
	$(MAKE) -C distros/kubernetes lint

# Helm chart validation
# Subcharts that cannot render standalone: they reference umbrella helpers or
# globals that only exist when rendered as part of the parent chart.
UMBRELLA_ONLY_CHARTS := csp-health-monitor event-exporter fault-quarantine \
                       fault-remediation health-events-analyzer mongodb-store \
                       node-drainer

# nvhv-health-monitor requires an NVHV image and none is published, so lint
# renders it with a placeholder; example.invalid never resolves.
HELM_LINT_NVHV_IMAGE := nvhv.image.repository=example.invalid/nvhv,nvhv.image.tag=lint

.PHONY: helm-lint
helm-lint:
	@echo "🎯 Validating Helm charts..."
	@# Ensure helm is available
	@if ! command -v helm >/dev/null 2>&1; then \
		echo "❌ Error: helm command not found. Please install Helm first."; \
		exit 1; \
	fi
	@echo "Using Helm version: $$(helm version --short)"
	@echo ""
	@# Main nvsentinel chart
	@echo "Validating main nvsentinel chart..."
	helm lint distros/kubernetes/nvsentinel/
	@echo ""
	@# Individual component charts
	@echo "Validating component charts..."
	@# Recipes run under /bin/sh, so this uses [ rather than [[.
	@# UMBRELLA_ONLY_CHARTS reference umbrella helpers (for example
	@# nvsentinel.mongodb.certVolume) or umbrella globals, so they cannot render
	@# standalone. They are skipped by name and reported, rather than being
	@# silently included in a success message they did not earn. They are still
	@# covered by the umbrella lint above and by helm-test.
	@for chart_dir in distros/kubernetes/nvsentinel/charts/*/; do \
		if [ -f "$$chart_dir/Chart.yaml" ]; then \
			chart_name=$$(basename "$$chart_dir"); \
			case " $(UMBRELLA_ONLY_CHARTS) " in \
				*" $$chart_name "*) \
					echo "Skipping $$chart_name (needs umbrella context)"; \
					continue;; \
			esac; \
			extra=""; \
			if [ "$$chart_name" = "nvhv-health-monitor" ]; then extra="--set $(HELM_LINT_NVHV_IMAGE)"; fi; \
			echo "Validating chart: $$chart_name"; \
			helm lint "$$chart_dir" -f distros/kubernetes/nvsentinel/values.yaml $$extra || exit 1; \
			echo "Testing template rendering for: $$chart_name"; \
			helm template "$$chart_name" "$$chart_dir" -f distros/kubernetes/nvsentinel/values.yaml $$extra >/dev/null || exit 1; \
			echo ""; \
		fi; \
	done
	@# The charts in UMBRELLA_ONLY_CHARTS ship disabled, so neither the parent
	@# lint above (which renders defaults) nor the loop above exercises them.
	@# Render once with every dependency condition turned on so they are
	@# validated with the parent chart context they need. The conditions are
	@# read from Chart.yaml so a newly added chart is picked up automatically.
	@echo "Validating disabled-by-default charts with full context..."
	helm template nvsentinel distros/kubernetes/nvsentinel \
		$$(grep -oE 'condition: *[a-zA-Z0-9_.]+' distros/kubernetes/nvsentinel/Chart.yaml \
			| awk '{print "--set "$$2"=true"}' | tr '\n' ' ') \
		--set $(subst nvhv.image,nvhv-health-monitor.nvhv.image,$(HELM_LINT_NVHV_IMAGE)) >/dev/null
	@echo ""
	@echo "✅ Parent chart, standalone-renderable component charts, and all charts with every dependency enabled validated"

# Helm chart unit tests
.PHONY: helm-test
helm-test:
	@echo "🧪 Running Helm chart unit tests..."
	@if ! helm plugin list | grep -q unittest; then \
		echo "❌ Error: helm-unittest plugin not found. Install with: helm plugin install https://github.com/helm-unittest/helm-unittest"; \
		exit 1; \
	fi
	@# The umbrella's own suite covers the cross-chart consistency checks, which
	@# no subchart can see. --with-subchart=false because the subchart suites
	@# address their templates by chart-relative path and are run separately
	@# below.
	@if [ -d "distros/kubernetes/nvsentinel/tests" ]; then \
		echo "Running unit tests for chart: nvsentinel (umbrella)"; \
		helm unittest --with-subchart=false distros/kubernetes/nvsentinel || exit 1; \
		echo ""; \
	fi
	@for chart_dir in distros/kubernetes/nvsentinel/charts/*/; do \
		if [ -d "$$chart_dir/tests" ]; then \
			chart_name=$$(basename "$$chart_dir"); \
			echo "Running unit tests for chart: $$chart_name"; \
			helm unittest "$$chart_dir" || exit 1; \
			echo ""; \
		fi; \
	done
	@# Shell tests for scripts shipped in the umbrella chart (need bash and jq).
	@for t in distros/kubernetes/nvsentinel/tests/*_test.sh; do \
		[ -e "$$t" ] || continue; \
		echo "Running shell test: $$t"; \
		bash "$$t" || exit 1; \
	done
	@echo "✅ All Helm chart unit tests passed"

# Log collector lint (shell script)
.PHONY: log-collector-lint
log-collector-lint: ## Lint shell scripts in log collector
	@echo "Linting log collector shell scripts..."
	$(MAKE) -C log-collector lint

# GPU reset lint (shell script)
.PHONY: gpu-reset-lint
gpu-reset-lint: ## Lint shell scripts in GPU reset
	@echo "Linting GPU reset shell scripts..."
	$(MAKE) -C gpu-reset lint

# Build targets (delegate to sub-Makefiles for better organization)
.PHONY: build-all
build-all: build-health-monitors build-main-modules ## Build all modules

# Build health monitors (delegate to health-monitors/Makefile)
.PHONY: build-health-monitors
build-health-monitors:
	@echo "Building all health monitors..."
	$(MAKE) -C health-monitors build-all

# Build non-health-monitor Go modules
.PHONY: build-main-modules
build-main-modules:
	@echo "Building non-health-monitor Go modules..."
	@for module in $(shell echo "$(GO_MODULES)" | tr ' ' '\n' | grep -v health-monitors); do \
		echo "Building $$module..."; \
		cd $$module && $(GO) build ./... && cd ..; \
	done

# Individual build targets for non-health-monitor modules
define make-build-target
.PHONY: build-$(1)
build-$(1):
	@echo "Building $(1)..."
	cd $(1) && $(GO) build ./...
endef

$(foreach module,$(shell echo "$(GO_MODULES)" | tr ' ' '\n' | grep -v health-monitors),$(eval $(call make-build-target,$(module))))

# Health monitor build targets (delegate to health-monitors/Makefile)
.PHONY: build-syslog-health-monitor
build-syslog-health-monitor:
	$(MAKE) -C health-monitors build-syslog-health-monitor

.PHONY: build-csp-health-monitor
build-csp-health-monitor:
	$(MAKE) -C health-monitors build-csp-health-monitor

.PHONY: build-gpu-health-monitor
build-gpu-health-monitor:
	$(MAKE) -C health-monitors build-gpu-health-monitor

# Clean targets (delegate to sub-Makefiles for better organization)
.PHONY: clean-all
clean-all: clean-health-monitors clean-main-modules ## Clean all modules

# Clean health monitors (delegate to health-monitors/Makefile)
.PHONY: clean-health-monitors
clean-health-monitors:
	@echo "Cleaning all health monitors..."
	$(MAKE) -C health-monitors clean-all

# Clean non-health-monitor Go modules
.PHONY: clean-main-modules
clean-main-modules:
	@echo "Cleaning non-health-monitor Go modules..."
	@for module in $(shell echo "$(GO_MODULES)" | tr ' ' '\n' | grep -v health-monitors); do \
		echo "Cleaning $$module..."; \
		$(MAKE) -C $$module clean || exit 1; \
	done

# Docker targets (delegate to docker/Makefile) - standardized build system
.PHONY: docker-all
docker-all: ## Build all Docker images
	@echo "Building all Docker images..."
	$(MAKE) -C docker build-all

.PHONY: docker-publish-all
docker-publish-all: ## Build and publish all Docker images
	@echo "Building and publishing all Docker images..."
	$(MAKE) -C docker publish-all

.PHONY: docker-setup-buildx
docker-setup-buildx: ## Setup Docker buildx builder
	$(MAKE) -C docker setup-buildx

# Ko targets - build Go container images without Docker
.PHONY: ko-build
ko-build: ## Build all ko-based container images locally
	@echo "Building all ko-based container images..."
	@./scripts/buildko.sh

.PHONY: ko-publish
ko-publish: ## Build and publish all ko-based container images
	@echo "Building and publishing all ko-based container images..."
	@./scripts/buildko.sh

# GPU health monitor Docker targets (special cases with DCGM versions)
.PHONY: docker-gpu-health-monitor-dcgm4
docker-gpu-health-monitor-dcgm4:
	$(MAKE) -C docker build-gpu-health-monitor-dcgm4

.PHONY: docker-gpu-health-monitor
docker-gpu-health-monitor:
	$(MAKE) -C docker build-gpu-health-monitor

# Individual module Docker targets
.PHONY: docker-syslog-health-monitor
docker-syslog-health-monitor:
	$(MAKE) -C docker build-syslog-health-monitor

.PHONY: docker-nvhv-health-monitor
docker-nvhv-health-monitor:
	$(MAKE) -C docker build-nvhv-health-monitor

.PHONY: docker-csp-health-monitor
docker-csp-health-monitor:
	$(MAKE) -C docker build-csp-health-monitor

.PHONY: docker-platform-connectors
docker-platform-connectors:
	$(MAKE) -C docker build-platform-connectors

.PHONY: docker-health-events-analyzer
docker-health-events-analyzer:
	$(MAKE) -C docker build-health-events-analyzer

.PHONY: docker-fault-quarantine
docker-fault-quarantine:
	$(MAKE) -C docker build-fault-quarantine

.PHONY: docker-labeler
docker-labeler:
	$(MAKE) -C docker build-labeler

.PHONY: docker-node-drainer
docker-node-drainer:
	$(MAKE) -C docker build-node-drainer

.PHONY: docker-fault-remediation
docker-fault-remediation:
	$(MAKE) -C docker build-fault-remediation

.PHONY: docker-janitor
docker-janitor:
	$(MAKE) -C docker build-janitor

.PHONY: docker-log-collector
docker-log-collector:
	$(MAKE) -C docker build-log-collector

# Health monitors group
.PHONY: docker-health-monitors
docker-health-monitors:
	$(MAKE) -C docker build-health-monitors

# Main modules group (non-health-monitors)
.PHONY: docker-main-modules
docker-main-modules:
	$(MAKE) -C docker build-main-modules

# ============================================================================
# Development Environment Targets
# ============================================================================
# Configuration variables
CTLPTL_CONFIG_FILE ?= .ctlptl.yaml
CLUSTER_NAME ?= kind-nvsentinel
REGISTRY_NAME ?= ctlptl-registry
REGISTRY_PORT ?= 5001
# Resources that tilt-ci builds and deploys at the same time. With 16, the image builds that
# start first leave free slots for short steps on the critical path, such as cert-manager.
TILT_MAX_PARALLEL_UPDATES ?= 16

# Tilt development targets
.PHONY: tilt-up
tilt-up: ## Start Tilt development environment
	@echo "Starting Tilt development environment..."
	@if ! command -v tilt >/dev/null 2>&1; then \
		echo "Error: tilt is not installed. Please install from https://tilt.dev/"; \
		exit 1; \
	fi
	tilt up -f tilt/Tiltfile

.PHONY: tilt-down
tilt-down: ## Stop Tilt development environment
	@echo "Stopping Tilt development environment..."
	@if command -v tilt >/dev/null 2>&1; then \
		tilt down -f tilt/Tiltfile; \
	else \
		echo "Warning: tilt is not installed"; \
	fi

.PHONY: tilt-ci
tilt-ci: ## Run Tilt in CI mode (no UI, waits for all resources)
	@echo "Running Tilt in CI mode (no UI)..."
	@if ! command -v tilt >/dev/null 2>&1; then \
		echo "Error: tilt is not installed. Please install from https://tilt.dev/"; \
		exit 1; \
	fi
	@echo "Starting Tilt with SKIP_KWOK_NODES_IN_TILT=1 (with retry logic)..."
	@for i in 1 2 3; do \
		echo "Attempt $$i of 3..."; \
		if SKIP_KWOK_NODES_IN_TILT=1 TILT_MAX_PARALLEL_UPDATES=$(TILT_MAX_PARALLEL_UPDATES) tilt ci -f tilt/Tiltfile --timeout=10m; then \
			echo "Tilt CI succeeded on attempt $$i"; \
			break; \
		else \
			if [ $$i -lt 3 ]; then \
				echo "Tilt CI failed on attempt $$i, retrying in 10 seconds..."; \
				sleep 10; \
			else \
				echo "Tilt CI failed after 3 attempts"; \
				exit 1; \
			fi; \
		fi; \
	done
	@echo "Creating KWOK nodes"
	@bash tilt/create-kwok-nodes.sh
	@echo "Waiting for all deployments to be ready..."
	@kubectl get deployments --all-namespaces --no-headers -o custom-columns=":metadata.namespace,:metadata.name" | while read ns name; do \
		echo "Waiting for deployment $$name in namespace $$ns..."; \
		kubectl rollout status deployment/$$name -n $$ns --timeout=300s || exit 1; \
	done
	@echo "Waiting for all daemonsets to be ready..."
	@kubectl get daemonsets --all-namespaces --no-headers -o custom-columns=":metadata.namespace,:metadata.name" | while read ns name; do \
		echo "Waiting for daemonset $$name in namespace $$ns..."; \
		kubectl rollout status daemonset/$$name -n $$ns --timeout=300s || exit 1; \
	done
	@echo "Waiting for all statefulsets to be ready..."
	@kubectl get statefulsets --all-namespaces --no-headers -o custom-columns=":metadata.namespace,:metadata.name" | while read ns name; do \
		echo "Waiting for statefulset $$name in namespace $$ns..."; \
		if kubectl rollout status statefulset/$$name -n $$ns --timeout=300s 2>/dev/null; then \
			echo "StatefulSet $$name rolled out successfully"; \
		else \
			echo "Rollout status not available, checking ready replicas..."; \
			desired=$$(kubectl get statefulset $$name -n $$ns -o jsonpath='{.spec.replicas}' 2>/dev/null); \
			if [ -z "$$desired" ]; then \
				echo "Failed to get replica count for statefulset $$name"; \
				exit 1; \
			fi; \
			timeout=300; elapsed=0; \
			while [ $$elapsed -lt $$timeout ]; do \
				ready=$$(kubectl get statefulset $$name -n $$ns -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo "0"); \
				if [ "$$ready" = "$$desired" ]; then \
					echo "StatefulSet $$name is ready ($$ready/$$desired replicas)"; \
					break; \
				fi; \
				if [ $$elapsed -eq 0 ] || [ $$((elapsed % 30)) -eq 0 ]; then \
					echo "Waiting for $$name: $$ready/$$desired replicas ready..."; \
				fi; \
				sleep 5; elapsed=$$((elapsed + 5)); \
			done; \
			if [ $$elapsed -ge $$timeout ]; then \
				echo "Timeout waiting for statefulset $$name"; \
				exit 1; \
			fi; \
		fi; \
	done
	@echo "All workloads are ready!"

# ctlptl cluster configuration
.PHONY: cluster-create
cluster-create: ## Create local ctlptl-managed Kind cluster with registry
	@echo "Creating local development cluster with ctlptl..."
	@if ! command -v ctlptl >/dev/null 2>&1; then \
		echo "Error: ctlptl is not installed. Please install from https://github.com/tilt-dev/ctlptl"; \
		echo "Installation options:"; \
		echo "  - Homebrew: brew install tilt-dev/tap/ctlptl"; \
		echo "  - Go: go install github.com/tilt-dev/ctlptl/cmd/ctlptl@latest"; \
		exit 1; \
	fi
	@if ! command -v docker >/dev/null 2>&1; then \
		echo "Error: docker is not installed. Please install Docker"; \
		exit 1; \
	fi
	@if ! command -v kind >/dev/null 2>&1; then \
		echo "Error: kind is not installed. Please install from https://kind.sigs.k8s.io/"; \
		exit 1; \
	fi
	@echo "Creating cluster and registry with ctlptl..."
	@if [ ! -f "$(CTLPTL_CONFIG_FILE)" ]; then \
		echo "Error: ctlptl config file $(CTLPTL_CONFIG_FILE) not found"; \
		exit 1; \
	fi
	@# kind's load balancer sends traffic to control planes that are not up yet
	@# while fewer than half are healthy, so joining one can fail at random.
	@# kind deletes the nodes of a cluster it fails to create, so try again.
	@for attempt in 1 2 3; do \
		if ctlptl apply -f $(CTLPTL_CONFIG_FILE); then \
			break; \
		fi; \
		if [ $$attempt -eq 3 ]; then \
			echo "Error: cluster creation failed after $$attempt attempts"; \
			exit 1; \
		fi; \
		echo "Cluster creation failed on attempt $$attempt, retrying..."; \
	done
	@echo "Waiting for all nodes to be ready..."
	@kubectl wait --for=condition=ready nodes --all --timeout=300s
	@echo "Raising kindnet memory limit"
	@kubectl -n kube-system patch daemonset kindnet -p '{"spec":{"template":{"spec":{"containers":[{"name":"kindnet-cni","resources":{"limits":{"memory":"250Mi"}}}]}}}}'
	@kubectl -n kube-system rollout status daemonset kindnet --timeout=300s
	@echo "Cluster created successfully!"
	@echo "Registry available at localhost:$(REGISTRY_PORT)"

.PHONY: cluster-delete
cluster-delete: ## Delete local ctlptl-managed cluster and registry
	@echo "Deleting local development cluster..."
	@if [ ! -f "$(CTLPTL_CONFIG_FILE)" ]; then \
		echo "Error: ctlptl config file $(CTLPTL_CONFIG_FILE) not found"; \
		exit 1; \
	fi
	ctlptl delete -f $(CTLPTL_CONFIG_FILE) || echo "Resources from $(CTLPTL_CONFIG_FILE) not found"

.PHONY: cluster-status
cluster-status: ## Show cluster and registry status
	@echo "=== Cluster Status ==="
	@if command -v ctlptl >/dev/null 2>&1; then \
		echo "ctlptl clusters:"; \
		ctlptl get clusters 2>/dev/null || echo "No ctlptl clusters found"; \
		echo ""; \
	fi
	@if command -v kubectl >/dev/null 2>&1 && kubectl cluster-info >/dev/null 2>&1; then \
		echo "Current kubectl context: $$(kubectl config current-context)"; \
		echo ""; \
		echo "Cluster nodes:"; \
		kubectl get nodes -o wide 2>/dev/null || echo "Unable to get nodes"; \
		echo ""; \
		echo "Registry status:"; \
		docker ps --filter "name=$(REGISTRY_NAME)" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || echo "Registry container not found"; \
	else \
		echo "No active cluster (kubectl not configured or cluster not accessible)"; \
	fi
	@echo "======================"

# Combined development environment targets
.PHONY: dev-env
dev-env: cluster-create tilt-up ## Create cluster and start Tilt (full development setup)

.PHONY: dev-env-clean
dev-env-clean: tilt-down cluster-delete ## Stop Tilt and delete cluster (full cleanup)

# Quick development workflow targets
.PHONY: dev-restart
dev-restart: tilt-down tilt-up ## Restart Tilt without recreating cluster

.PHONY: dev-reset
dev-reset: dev-env-clean dev-env ## Full reset (tear down and recreate everything)

# Tilt end-to-end test target for CI
.PHONY: e2e-test-ci
e2e-test-ci: tilt-ci ## Run end-to-end test suite in CI mode
	$(MAKE) -C tests test-ci

# Tilt end-to-end test target
.PHONY: e2e-test
e2e-test:
	$(MAKE) -C tests test

# Kubernetes Helm targets (delegate to distros/kubernetes/Makefile)
.PHONY: kubernetes-distro-helm-publish
kubernetes-distro-helm-publish:
	$(MAKE) -C distros/kubernetes helm-publish

# Individual Docker build targets (delegate to docker/Makefile)
# Use: make -C docker build-<module-name>

# Utility targets
.PHONY: list-modules
list-modules: ## List all modules (Go, Python, container-only)
	@echo "Go modules:"
	@for module in $(GO_MODULES); do echo "  $$module"; done
	@echo "Python modules:"
	@for module in $(PYTHON_MODULES); do echo "  $$module"; done
	@echo "Container-only modules:"
	@for module in $(CONTAINER_MODULES); do echo "  $$module"; done

.PHONY: help
help: ## Display available make targets
	@echo "nvsentinel Main Makefile"
	@echo ""
	@echo "Available targets:"
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort -u | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-30s\033[0m %s\n", $$1, $$2}'
	@echo ""
	@echo "Configuration variables:"
	@echo "  GO_VERSION=$(GO_VERSION), GOLANGCI_LINT_VERSION=$(GOLANGCI_LINT_VERSION)"
	@echo "  CTLPTL_CONFIG_FILE=$(CTLPTL_CONFIG_FILE), REGISTRY_PORT=$(REGISTRY_PORT)"
	@echo ""
	@echo "Sub-Makefiles: health-monitors/, docker/, distros/kubernetes/, tests/"

#==============================================================================
# PostgreSQL Schema Management
#==============================================================================

.PHONY: validate-postgres-schema
validate-postgres-schema: ## Validate PostgreSQL schema consistency between docs and Helm values
	@./scripts/validate-postgres-schema.sh

.PHONY: update-helm-postgres-schema
update-helm-postgres-schema: ## Update Helm values file with schema from docs/postgresql-schema.sql
	@./scripts/update-helm-postgres-schema.sh

