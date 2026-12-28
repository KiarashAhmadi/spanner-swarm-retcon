SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

# Pinned Go analysis tools, fetched into the Go module cache on first use.
STATICCHECK := go run honnef.co/go/tools/cmd/staticcheck@v0.8.2
DEADCODE := go run golang.org/x/tools/cmd/deadcode@v0.54.0

.PHONY: help check check-go check-python check-dashboard check-terraform check-integration check-demo smoke-deployed smoke-support-portal portal-deploy portal-pause

help: ## Show available targets
	@echo "Retcon workflow targets:"
	@echo "  make check                 Run Go, Python, and dashboard formatting, lint, build, and tests (offline)"
	@echo "  make check-go              Run gofmt, go mod tidy -diff, go vet (incl. integration tag), go build, staticcheck, deadcode, and go test in controlplane/"
	@echo "  make check-python          Run ruff check, ruff format --check, and offline pytest in sdk/, demo/, mcp/, and e2e/"
	@echo "  make check-dashboard       Run gofmt/mod tidy/vet/build/staticcheck/deadcode/test in dashboard/ and typecheck/build/test in dashboard/web/"
	@echo "  make check-terraform       Run terraform fmt -check, init -backend=false, and validate across infra/terraform/"
	@echo "  make check-integration     Run Go, Python, demo, and e2e integration tests on a real Spanner instance"
	@echo "  make check-demo            Run the M5.2 five PoC acceptance checks with real Gemini and real Spanner"
	@echo "  make smoke-deployed        Run the deployed Cloud Run + Spanner smoke test"
	@echo "  make smoke-support-portal  Run the deployed Cloud Support Portal smoke test"
	@echo "  make portal-deploy         Deploy or update the isolated Cloud Support Portal stack"
	@echo "  make portal-pause          Pause the Cloud Support Portal worker pools, schedules, queue, and intake"

check: check-go check-python check-dashboard ## Run all offline Go, Python, and dashboard checks

check-go: ## Verify Go formatting, module tidiness, vet, build, staticcheck, dead code, and unit tests
	cd controlplane && \
		unformatted="$$(gofmt -l .)" && \
		if [ -n "$$unformatted" ]; then \
			echo "Unformatted Go files:"; \
			echo "$$unformatted"; \
			exit 1; \
		fi && \
		go mod tidy -diff && \
		go vet ./... && \
		go vet -tags integration ./... && \
		go build ./... && \
		$(STATICCHECK) -tags integration ./... && \
		dead="$$($(DEADCODE) -test -tags integration ./... || echo "deadcode failed to run")" && \
		if [ -n "$$dead" ]; then \
			echo "Unreachable Go functions (remove them or add a caller):"; \
			echo "$$dead"; \
			exit 1; \
		fi && \
		go test ./...

check-python: ## Verify Python lint, formatting, and offline tests across sdk/, demo/, mcp/, and e2e/
	cd sdk && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	cd demo && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration and not portal_integration"
	cd mcp && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	cd e2e && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration and not demo and not deployed and not portal_deployed"

check-dashboard: ## Verify dashboard Go proxy and React frontend (offline; requires dashboard/web/node_modules)
	cd dashboard && \
		unformatted="$$(find . -path './web/node_modules' -prune -o -path './web/dist' -prune -o -name '*.go' -exec gofmt -l {} +)" && \
		if [ -n "$$unformatted" ]; then \
			echo "Unformatted Go files in dashboard/:"; \
			echo "$$unformatted"; \
			exit 1; \
		fi && \
		go mod tidy -diff && \
		go vet ./... && \
		go build -o /dev/null . && \
		$(STATICCHECK) ./... && \
		dead="$$($(DEADCODE) -test ./... || echo "deadcode failed to run")" && \
		if [ -n "$$dead" ]; then \
			echo "Unreachable Go functions in dashboard/ (remove them or add a caller):"; \
			echo "$$dead"; \
			exit 1; \
		fi && \
		go test ./...
	cd dashboard/web && \
		if [ ! -d node_modules ]; then \
			echo "dashboard/web/node_modules is missing; run 'cd dashboard/web && npm ci' first." >&2; \
			exit 1; \
		fi && \
		npm run typecheck && \
		npm run build && \
		npm run build:support && \
		npm test

check-terraform: ## Format-check and validate all Terraform modules, examples, and live roots (needs provider download access)
	terraform fmt -check -recursive infra/terraform
	for dir in \
		infra/terraform/modules/retcon \
		infra/terraform/modules/retcon-build \
		infra/terraform/examples/basic \
		infra/terraform/examples/private \
		infra/terraform/live/build \
		infra/terraform/live/runtime \
		infra/terraform/live/support-portal; do \
		echo "==> terraform validate $${dir}"; \
		terraform -chdir="$${dir}" init -backend=false -input=false -no-color >/dev/null; \
		terraform -chdir="$${dir}" validate -no-color; \
	done

check-integration: ## Run Go, Python, demo, and e2e integration tests in temporary Spanner DBs
	cd controlplane && \
		go run ./internal/testdb/withdb --secondary --extra-ddl ../controlplane/internal/testdb/testdata/generic_fixture.sql -- bash -euo pipefail -c ' \
			go test -v -p 1 -tags integration ./... && \
			(cd ../sdk && uv run python -m pytest -q -m integration) && \
			(cd ../mcp && uv run pytest -q -m integration) && \
			(cd ../e2e && uv run pytest -q -m "integration and not demo and not deployed and not portal_deployed" --ignore=tests/test_multi_run_isolation.py)' && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			(cd ../demo && uv run pytest -q -m "integration and not portal_integration") && \
			(cd ../e2e && uv run pytest -q tests/test_multi_run_isolation.py)' && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql --extra-ddl ../demo/schema/support_portal.sql -- bash -euo pipefail -c ' \
			(cd ../demo && uv run pytest -q -m portal_integration)'

check-demo: ## Run M5.2 five PoC acceptance checks (real Gemini + real Spanner) in a fresh temporary DB
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			cd ../e2e && uv run pytest -s -v -m demo'

smoke-deployed: ## Run deployed Cloud Run + Spanner smoke test (no local binaries, no DB create/drop)
	cd e2e && uv run pytest -s -v -m deployed

smoke-support-portal: ## Run deployed Cloud Support Portal smoke test
	cd e2e && uv run pytest -s -v -m portal_deployed

portal-deploy: ## Deploy or update the isolated Cloud Support Portal stack
	./infra/portal-deploy.sh

portal-pause: ## Pause the Cloud Support Portal worker pools, schedules, queue, and intake
	./infra/portal-teardown.sh --pause
