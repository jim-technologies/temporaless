SHELL := bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

GO ?= go
GO_PKGS ?= ./...
GOLANGCI_LINT ?= $(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0

.PHONY: help help-all fmt test validate build generate release

help: ## One-screen help (make help-all for every target)
	@grep -hE '^(fmt|test|validate|build|generate|release):.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  make %-12s %s\n", $$1, $$2}'
	@echo ""
	@echo "Everything else: make help-all"

help-all: ## Every target with its description
	@grep -hE '^[a-zA-Z0-9_-]+:.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  make %-24s %s\n", $$1, $$2}'

fmt: ## Rewrite formatting in place for every language
	scripts/fmt

test: ## Run the full offline test suite across every language
	scripts/test

validate: ## Run the full cross-language offline gate
	scripts/validate

build: ## Produce artifacts locally (console, Go, TypeScript, Rust)
	scripts/build

generate: ## Regenerate protobuf SDK sources and descriptor
	scripts/generate

release: ## Tag vVERSION and push (refuses a dirty or unpushed tree)
	scripts/release

include make/tasks.mk
