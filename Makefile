SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

.PHONY: help check check-go check-python check-dashboard check-terraform check-integration check-demo smoke-deployed

help: ## Show available targets
	@echo "Retcon workflow targets:"
	@echo "  make check              Run Go, Python, and dashboard formatting, lint, build, and tests (offline)"
	@echo "  make check-go           Run gofmt, go vet (incl. integration tag), go build, and go test in controlplane/"
	@echo "  make check-python       Run ruff check, ruff format --check, and offline pytest in sdk/, demo/, mcp/, and e2e/"
	@echo "  make check-dashboard    Run gofmt/vet/build/test in dashboard/ and typecheck/build/test in dashboard/web/"
	@echo "  make check-terraform    Run terraform fmt -check, init -backend=false, and validate across infra/terraform/"
	@echo "  make check-integration  Run Go, Python, demo, and e2e integration tests on a real Spanner instance"
	@echo "  make check-demo         Run the M5.2 five PoC acceptance checks with real Gemini and real Spanner"
	@echo "  make smoke-deployed     Run the deployed Cloud Run + Spanner smoke test"

check: check-go check-python check-dashboard ## Run all offline Go, Python, and dashboard checks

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

check-python: ## Verify Python lint, formatting, and offline tests across sdk/, demo/, mcp/, and e2e/
	cd sdk && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	cd demo && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	cd mcp && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	cd e2e && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration and not demo and not deployed"

check-dashboard: ## Verify dashboard Go proxy and React frontend (offline; requires dashboard/web/node_modules)
	cd dashboard && \
		unformatted="$$(find . -path './web/node_modules' -prune -o -path './web/dist' -prune -o -name '*.go' -exec gofmt -l {} +)" && \
		if [ -n "$$unformatted" ]; then \
			echo "Unformatted Go files in dashboard/:"; \
			echo "$$unformatted"; \
			exit 1; \
		fi && \
		go vet ./... && \
		go build -o /dev/null . && \
		go test ./...
	cd dashboard/web && \
		if [ ! -d node_modules ]; then \
			echo "dashboard/web/node_modules is missing; run 'cd dashboard/web && npm ci' first." >&2; \
			exit 1; \
		fi && \
		npm run typecheck && \
		npm run build && \
		if node -e 'const s = require("./package.json").scripts || {}; process.exit(s.test && !s.test.includes("no test specified") ? 0 : 1)'; then \
			npm test; \
		fi

check-terraform: ## Format-check and validate all Terraform modules, examples, and live roots (needs provider download access)
	terraform fmt -check -recursive infra/terraform
	for dir in \
		infra/terraform/modules/retcon \
		infra/terraform/modules/retcon-build \
		infra/terraform/examples/basic \
		infra/terraform/examples/private \
		infra/terraform/live/build \
		infra/terraform/live/runtime; do \
		echo "==> terraform validate $${dir}"; \
		terraform -chdir="$${dir}" init -backend=false -input=false -no-color >/dev/null; \
		terraform -chdir="$${dir}" validate -no-color; \
	done

check-integration: ## Run Go, Python, demo, and e2e integration tests in temporary Spanner DBs
	cd controlplane && \
		go run ./internal/testdb/withdb --secondary --extra-ddl ../controlplane/internal/testdb/testdata/generic_fixture.sql -- bash -euo pipefail -c ' \
			go test -v -p 1 -tags integration ./... && \
			(cd ../sdk && \
				if uv run python -c "import google.cloud.spanner" 2>/dev/null; then \
					uv run python -m pytest -q -m integration; \
				else \
					uv run --with "google-cloud-spanner>=3.72.0" python -m pytest -q -m integration; \
				fi) && \
			if [ -f ../mcp/pyproject.toml ]; then \
				(cd ../mcp && uv run pytest -q -m integration); \
			fi && \
			if [ -d ../e2e ]; then \
				if [ -f ../e2e/go.mod ] && [ -n "$$(find ../e2e -name "*_test.go" -print -quit)" ]; then \
					(cd ../e2e && go test -v -p 1 -tags integration ./...); \
				fi; \
				if [ -n "$$(find ../e2e -name "test_*.py" -print -quit)" ]; then \
					if [ -f ../e2e/pyproject.toml ]; then \
						(cd ../e2e && uv run pytest -q -m "integration and not demo and not deployed" --ignore=tests/test_multi_run_isolation.py); \
					else \
						(cd ../sdk && uv run pytest -q -m "integration and not demo and not deployed" --ignore=../e2e/tests/test_multi_run_isolation.py ../e2e); \
					fi; \
				fi; \
			fi' && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			if [ -f ../demo/pyproject.toml ] && [ -n "$$(find ../demo/tests -name "test_*.py" -print -quit 2>/dev/null)" ]; then \
				(cd ../demo && uv run pytest -q -m integration); \
			fi && \
			if [ -f ../e2e/tests/test_multi_run_isolation.py ]; then \
				(cd ../e2e && uv run pytest -q tests/test_multi_run_isolation.py); \
			fi'

check-demo: ## Run M5.2 five PoC acceptance checks (real Gemini + real Spanner) in a fresh temporary DB
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			cd ../e2e && uv run pytest -s -v -m demo'

smoke-deployed: ## Run deployed Cloud Run + Spanner smoke test (no local binaries, no DB create/drop)
	cd e2e && uv run pytest -s -v -m deployed
