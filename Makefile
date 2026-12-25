SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

.PHONY: help check check-go check-python check-integration check-demo smoke-deployed

help: ## Show available targets
	@echo "Retcon workflow targets:"
	@echo "  make check              Run Go and Python formatting, lint, build, and tests (offline)"
	@echo "  make check-go           Run gofmt, go vet (incl. integration tag), go build, and go test in controlplane/"
	@echo "  make check-python       Run ruff check, ruff format --check, and offline pytest in sdk/, demo/, and e2e/"
	@echo "  make check-integration  Run Go, Python, demo, and e2e integration tests on a real Spanner instance"
	@echo "  make check-demo         Run the M5.2 five PoC acceptance checks with real Gemini and real Spanner"
	@echo "  make smoke-deployed     Run the deployed Cloud Run + Spanner + BigQuery smoke test"

check: check-go check-python ## Run all offline Go and Python checks

check-go: ## Verify Go formatting, vet, build, and unit tests
	cd controlplane && \
		unformatted="$$(gofmt -l .)" && \
		if [ -n "$$unformatted" ]; then \
			echo "Unformatted Go files:"; \
			echo "$$unformatted"; \
			exit 1; \
		fi && \
		go vet ./... && \
		go vet -tags integration ./... && \
		go build ./... && \
		go test ./...

check-python: ## Verify Python lint, formatting, and offline tests across sdk/, demo/, and e2e/
	cd sdk && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	cd demo && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	cd e2e && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration and not demo and not deployed"

check-integration: ## Run Go, Python, demo, and e2e integration tests in one temporary Spanner DB
	cd controlplane && \
		go run ./internal/testdb/withdb -- bash -euo pipefail -c ' \
			go test -v -p 1 -tags integration ./... && \
			(cd ../sdk && \
				if uv run python -c "import google.cloud.spanner" 2>/dev/null; then \
					uv run python -m pytest -q -m integration; \
				else \
					uv run --with "google-cloud-spanner>=3.72.0" python -m pytest -q -m integration; \
				fi) && \
			if [ -f ../demo/pyproject.toml ] && [ -n "$$(find ../demo/tests -name "test_*.py" -print -quit 2>/dev/null)" ]; then \
				(cd ../demo && uv run pytest -q -m integration); \
			fi && \
			if [ -d ../e2e ]; then \
				if [ -f ../e2e/go.mod ] && [ -n "$$(find ../e2e -name "*_test.go" -print -quit)" ]; then \
					(cd ../e2e && go test -v -p 1 -tags integration ./...); \
				fi; \
				if [ -n "$$(find ../e2e -name "test_*.py" -print -quit)" ]; then \
					if [ -f ../e2e/pyproject.toml ]; then \
						(cd ../e2e && uv run pytest -q -m "integration and not demo and not deployed"); \
					else \
						(cd ../sdk && uv run pytest -q -m "integration and not demo and not deployed" ../e2e); \
					fi; \
				fi; \
			fi'

check-demo: ## Run M5.2 five PoC acceptance checks (real Gemini + real Spanner) in a fresh temporary DB
	cd controlplane && \
		go run ./internal/testdb/withdb -- bash -euo pipefail -c ' \
			cd ../e2e && uv run pytest -s -v -m demo'

smoke-deployed: ## Run deployed Cloud Run + Spanner + BigQuery smoke test (no local binaries, no DB create/drop)
	cd e2e && uv run pytest -s -v -m deployed
