SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

.PHONY: help check check-go check-python emulator

help: ## Show available targets
	@echo "Retcon workflow targets:"
	@echo "  make check          Run Go and Python formatting, lint, build, and tests"
	@echo "  make check-go       Run gofmt, go vet, go build, and go test in controlplane/"
	@echo "  make check-python   Run ruff check, ruff format --check, and pytest in sdk/"
	@echo "  make emulator       Download (if needed) and run the Cloud Spanner emulator"

check: check-go check-python ## Run all Go and Python checks

check-go: ## Verify Go formatting, vet, build, and tests
	cd controlplane && \
		unformatted="$$(gofmt -l .)" && \
		if [ -n "$$unformatted" ]; then \
			echo "Unformatted Go files:"; \
			echo "$$unformatted"; \
			exit 1; \
		fi && \
		go vet ./... && \
		go build ./... && \
		go test ./...

check-python: ## Verify Python lint, formatting, and tests
	cd sdk && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q

emulator: ## Run the local Cloud Spanner emulator in the foreground
	./scripts/emulator.sh
