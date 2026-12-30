# Store Client SDK Makefile
# Individual module build and test targets

# Copyright (c) 2025, NVIDIA CORPORATION. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# =============================================================================
# MODULE-SPECIFIC CONFIGURATION
# =============================================================================

IS_GO_MODULE := 1
HAS_DOCKER := 0

# =============================================================================
# INCLUDE SHARED DEFINITIONS
# =============================================================================

include ../make/common.mk
include ../make/go.mk

# Paths for generated files (must be after common.mk to get REPO_ROOT)
API_DIR := api/v1alpha1
CRD_OUTPUT_DIR := $(REPO_ROOT)/distros/kubernetes/nvsentinel/charts/k8s-datastore/crds

# Test setup commands for kubebuilder envtest
# Version is centrally managed in .versions.yaml
TEST_SETUP_COMMANDS := \
	go install sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION) && \
	eval $$(setup-envtest use --use-env -p env) &&

# =============================================================================
# DEFAULT TARGET
# =============================================================================

.PHONY: all
all: lint-test

# =============================================================================
# CODE GENERATION TARGETS
# =============================================================================

.PHONY: generate
generate: ## Generate the NodeHealth CRD into the Helm chart, and the DeepCopy code
	@$(CONTROLLER_GEN) +crd:headerFile="../.github/headers/LICENSE_YAML" paths=./$(API_DIR) output:crd:dir=$(CRD_OUTPUT_DIR)
	@$(CONTROLLER_GEN) +object:headerFile="../.github/headers/LICENSE_GO" paths=./$(API_DIR)

# =============================================================================
# MODULE HELP
# =============================================================================

.PHONY: help
help:
	@echo "Store Client SDK Makefile - Using nvsentinel make/*.mk standards"
	@echo ""
	@echo "This is a library module providing datastore abstraction."
	@echo ""
	@echo "Configuration (environment variables):"
	@echo "  MODULE_NAME=$(MODULE_NAME)"
	@echo "  REPO_ROOT=$(REPO_ROOT)"
	@echo "  IS_GO_MODULE=1 (Go library module)"
	@echo "  HAS_DOCKER=0 (no Docker builds)"
	@echo ""
	@echo "Main targets:"
	@echo "  all        - Run lint-test (default)"
	@echo "  lint-test  - Run full lint and test suite"
	@echo "  ci-test    - Run CI test suite (alias for lint-test)"
	@echo ""
	@echo "Individual targets:"
	@echo "  vet, lint, test, coverage, build, clean"
	@echo ""
	@echo "Note: Docker targets are disabled for this library module"
	@echo ""
	@echo "Module-specific notes:"
	@echo "  - Library module with pluggable datastore providers"
	@echo "  - No binary output or Docker builds"
	@echo "  - Uses only public Go dependencies"
