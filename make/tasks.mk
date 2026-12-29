.PHONY: audit version-check version-set public-surface \
        fmt-go fmt-proto fmt-py fmt-rs fmt-check vet lint \
        lint-proto lint-go lint-py lint-ts lint-rs \
        test-go test-ts test-py test-rs build-console image-check ts-check tidy-check

audit: ## Network-dependent supply-chain audits (vulnerabilities and Git installability)
	scripts/audit

version-check: ## Verify every SDK and adapter uses the root VERSION
	python3 scripts/check_versions.py

version-set: ## Synchronize every SDK and adapter (usage: make version-set VERSION=X.Y.Z)
	@test -n "$(VERSION)" || { echo "VERSION is required"; exit 2; }
	python3 scripts/set_version.py "$(VERSION)"

public-surface: ## Guard the public surface: tracked content, paths, and unpushed commit messages
	scripts/public-surface-check
	scripts/public-surface-check-test

fmt-go: ## Rewrite Go sources in place with gofmt
	scripts/fmt go

fmt-proto: ## Rewrite protobuf sources in place with buf format
	scripts/fmt proto

fmt-py: ## Rewrite every Python project in scripts/python-projects with ruff format
	scripts/fmt py

fmt-rs: ## Rewrite Rust sources in place with cargo fmt (when cargo is installed)
	scripts/fmt rs

fmt-check: ## Fail if any Go source is not gofmt-clean
	scripts/gofmt-check

vet: ## Run go vet across all packages
	$(GO) vet $(GO_PKGS)

lint-proto: ## Lint protobuf definitions with buf
	scripts/lint proto

lint-go: ## Run Go static linters (golangci-lint and go vet)
	GO="$(GO)" GO_PKGS="$(GO_PKGS)" GOLANGCI_LINT="$(GOLANGCI_LINT)" scripts/lint go

lint-py: ## Run Python static linter (ruff) across all uv projects
	scripts/lint py

lint-ts: ## Run TypeScript static checks (SDK and console UI)
	scripts/lint ts

lint-rs: ## Run Rust clippy across the workspace (when cargo is installed)
	scripts/lint rs

lint: lint-proto lint-go lint-py lint-ts lint-rs ## Run offline static linters across Go, Python, TypeScript, Rust, and Protobuf

test-go: ## Run go test with the race detector (GO_PKGS narrows packages)
	scripts/test go

test-ts: ## Run TypeScript client and console UI host tests
	scripts/test ts

test-py: ## Run every Python project's tests in scripts/python-projects
	scripts/test py

test-rs: ## Run the Rust workspace tests (when cargo is installed)
	scripts/test rs

build-console: ## Build the optional read-only console UI and binary (build/temporaless-console)
	scripts/build-console

image-check: ## Build, smoke, and scan the console image from HEAD (needs Docker)
	scripts/image-check

ts-check: ## Run the TypeScript client build and tests
	npm run check

tidy-check: ## Verify go.mod / go.sum are tidy
	$(GO) mod tidy -diff
