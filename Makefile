SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

# Pinned Go analysis tools, fetched into the Go module cache on first use.
STATICCHECK := go run honnef.co/go/tools/cmd/staticcheck@v0.8.2
DEADCODE := go run golang.org/x/tools/cmd/deadcode@v0.54.0

# Explicit infra Python helpers and repository-wide checks linted with e2e/'s ruff config (invoked from e2e/).
INFRA_DEPLOY_PY := ../infra/deploy_inputs.py ../infra/deploy_plan.py
# Explicit demo infra Python helpers linted with demo/'s ruff config (invoked from demo/).
DEMO_INFRA_DEPLOY_PY := infra/portal_inputs.py infra/portal_plan.py
REPO_CHECKS_DIR := ../repo_checks

# Report phase start, outcome, and elapsed wall seconds without weakening -euo pipefail.
PHASE_TRAP = start=$$SECONDS; trap 'rc=$$?; elapsed=$$((SECONDS - start)); if [ "$$rc" -eq 0 ]; then echo "==> $$phase: OK ($${elapsed}s)"; else echo "==> $$phase: FAILED (exit $$rc, $${elapsed}s)" >&2; fi' EXIT; echo "==> $$phase"

.PHONY: help check check-go check-python check-dashboard check-dashboard-go check-web check-portal-app check-portal-go check-portal-web check-portal check-shell check-deploy check-terraform check-integration check-integration-core check-integration-demo check-integration-portal check-demo smoke-deployed smoke-demo-scripted smoke-demo-gemini smoke-support-portal portal-deploy portal-pause

help: ## Show available targets
	@echo "Retcon workflow targets:"
	@echo ""
	@echo "Mandatory full gates (run before commit / task completion):"
	@echo "  make check                     Run all offline Go, Python, dashboard, portal app, and shell syntax checks (supports make -j2 check)"
	@echo "  make check-integration         Run all three integration phases sequentially in temporary Spanner DBs (stays serial under -j)"
	@echo "  make check-terraform           Run terraform fmt -check, init -backend=false, and validate across all 8 roots (infra/terraform/ and demo/infra/terraform/)"
	@echo ""
	@echo "Focused iteration targets (do not replace make check or make check-integration):"
	@echo "  make check-go                  Run gofmt, go mod tidy -diff, go vet (incl. integration tag), go build, staticcheck, deadcode, and go test in controlplane/"
	@echo "  make check-python              Run ruff check, ruff format --check, and offline pytest in demo/, mcp/, e2e/, and repo_checks/ (plus ruff on infra/ and demo/infra/ deploy helpers)"
	@echo "  make check-dashboard           Run check-dashboard-go and check-web (offline)"
	@echo "  make check-dashboard-go        Run gofmt/mod tidy/vet/build/staticcheck/deadcode/test in dashboard/"
	@echo "  make check-web                 Run typecheck, Vite build (dist/), and Vitest in dashboard/web/"
	@echo "  make check-portal-app          Run check-portal-go and check-portal-web (offline)"
	@echo "  make check-portal-go           Run gofmt/mod tidy/vet/build/staticcheck/deadcode/test in demo/portal/"
	@echo "  make check-portal-web          Run typecheck, Vite build (dist/), Vitest in demo/portal/web/, and broken-portal TS isolation check"
	@echo "  make check-portal              Run ruff and offline portal pytest (tests/test_portal_offline.py) in demo/"
	@echo "  make check-shell               Syntax-check each infra/*.sh and demo/infra/*.sh script separately with bash -n"
	@echo "  make check-deploy              Run check-shell plus ruff on infra/ and demo/infra/ deploy helpers and offline deploy tests in e2e/ and demo/ (excl. test_deployed*.py)"
	@echo "  make check-integration-core    Phase 1: Go (-p 1), mcp/, and core e2e/ on --secondary generic fixture"
	@echo "  make check-integration-demo    Phase 2: demo/ swarm integration tests and multi-run isolation"
	@echo "  make check-integration-portal  Phase 3: demo/ portal_integration on layered portal fixture"
	@echo ""
	@echo "Explicit paid / deployed / rollout targets:"
	@echo "  make check-demo                Run the M5.2 five PoC acceptance checks with real Gemini and real Spanner"
	@echo "  make smoke-deployed            Run the generic deployed Cloud Run + Spanner smoke tests in e2e/"
	@echo "  make smoke-demo-scripted       Run the required scripted deployed swarm smoke test in demo/ (no Gemini calls)"
	@echo "  make smoke-demo-gemini         Run the opt-in real-Gemini deployed swarm smoke test in demo/ (requires RETCON_DEMO_ALLOW_PAID=true)"
	@echo "  make smoke-support-portal      Run the deployed Cloud Support Portal smoke test"
	@echo "  make portal-deploy             Deploy or update the isolated Cloud Support Portal stack"
	@echo "  make portal-pause              Pause the Cloud Support Portal schedules, queue, and intake"

# Independent offline groups with no shared writes (safe with `make -j2 check`).
# Do not run overlapping focused targets (e.g. check-portal or check-deploy) alongside check-python under -j.
check: check-go check-python check-dashboard check-portal-app check-shell ## Run all offline Go, Python, dashboard, portal app, and shell syntax checks

check-go: ## Verify Go formatting, module tidiness, vet, build, staticcheck, dead code, and unit tests
	@phase=check-go; $(PHASE_TRAP); \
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

check-python: ## Verify Python lint, formatting, and offline tests across demo/, mcp/, e2e/, and repo_checks/
	@phase="check-python (demo)"; $(PHASE_TRAP); \
	cd demo && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed"
	@phase="check-python (mcp)"; $(PHASE_TRAP); \
	cd mcp && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration"
	@phase="check-python (e2e)"; $(PHASE_TRAP); \
	cd e2e && \
		uv run ruff check . $(INFRA_DEPLOY_PY) && \
		uv run ruff format --check . $(INFRA_DEPLOY_PY) && \
		uv run pytest -q -m "not integration and not deployed"
	@phase="check-python (repo)"; $(PHASE_TRAP); \
	cd e2e && \
		uv run ruff check $(REPO_CHECKS_DIR) && \
		uv run ruff format --check $(REPO_CHECKS_DIR) && \
		uv run pytest -q --noconftest $(REPO_CHECKS_DIR)

check-dashboard: check-dashboard-go check-web ## Verify dashboard Go proxy and React frontend (offline; requires dashboard/web/node_modules)

check-dashboard-go: ## Verify dashboard Go proxy (offline)
	@phase=check-dashboard-go; $(PHASE_TRAP); \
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

check-web: ## Verify dashboard frontend typecheck, Vite build, and Vitest (offline)
	@phase=check-web; $(PHASE_TRAP); \
	cd dashboard/web && \
		if [ ! -d node_modules ]; then \
			echo "dashboard/web/node_modules is missing; run 'cd dashboard/web && npm ci' first." >&2; \
			exit 1; \
		fi && \
		npm run build && \
		npm test

check-portal-app: check-portal-go check-portal-web ## Verify portal Go proxy and React frontend (offline; requires demo/portal/web/node_modules and dashboard/web/node_modules)

check-portal-go: ## Verify portal Go proxy (offline)
	@phase=check-portal-go; $(PHASE_TRAP); \
	cd demo/portal && \
		unformatted="$$(find . -path './web/node_modules' -prune -o -path './web/dist' -prune -o -name '*.go' -exec gofmt -l {} +)" && \
		if [ -n "$$unformatted" ]; then \
			echo "Unformatted Go files in demo/portal/:"; \
			echo "$$unformatted"; \
			exit 1; \
		fi && \
		go mod tidy -diff && \
		go vet ./... && \
		go build -o /dev/null . && \
		$(STATICCHECK) ./... && \
		dead="$$($(DEADCODE) -test ./... || echo "deadcode failed to run")" && \
		if [ -n "$$dead" ]; then \
			echo "Unreachable Go functions in demo/portal/ (remove them or add a caller):"; \
			echo "$$dead"; \
			exit 1; \
		fi && \
		go test ./...

check-portal-web: ## Verify portal frontend typecheck, Vite build, Vitest, and broken-portal TS isolation (offline)
	@phase=check-portal-web; $(PHASE_TRAP); \
	if [ ! -d demo/portal/web/node_modules ]; then \
		echo "demo/portal/web/node_modules is missing; run 'cd demo/portal/web && npm ci' first." >&2; \
		exit 1; \
	fi && \
	if [ ! -d dashboard/web/node_modules ]; then \
		echo "dashboard/web/node_modules is missing; run 'cd dashboard/web && npm ci' first." >&2; \
		exit 1; \
	fi && \
	(cd demo/portal/web && npm run build && npm test) && \
	( \
		repo_root="$$(pwd)"; \
		tmp="$$(mktemp -d)"; \
		trap 'rm -rf "$$tmp"' EXIT; \
		mkdir -p "$$tmp/dashboard/web" "$$tmp/demo/portal/web"; \
		shopt -s nullglob; \
		for app in dashboard/web demo/portal/web; do \
			for entry in "$$repo_root/$$app"/*; do \
				base="$$(basename "$$entry")"; \
				case "$$base" in node_modules|dist|dist-support) continue ;; esac; \
				cp -a "$$entry" "$$tmp/$$app/$$base"; \
			done; \
		done; \
		ln -s "$$repo_root/dashboard/web/node_modules" "$$tmp/dashboard/web/node_modules"; \
		ln -s "$$repo_root/demo/portal/web/node_modules" "$$tmp/demo/portal/web/node_modules"; \
		printf '\nconst __retcon_broken_portal_ts: number = "intentional-compile-error";\n' >> "$$tmp/demo/portal/web/src/support/main.tsx"; \
		if (cd "$$tmp/demo/portal/web" && npm run typecheck >/dev/null 2>&1); then \
			echo "Expected deliberate portal TypeScript error to fail typecheck." >&2; \
			exit 1; \
		fi; \
		(cd "$$tmp/dashboard/web" && npm run build); \
	)

check-portal: ## Verify Cloud Support Portal Python lint, formatting, and offline tests in demo/
	@phase=check-portal; $(PHASE_TRAP); \
	cd demo && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q -m "not integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed" tests/test_portal_offline.py

check-shell: ## Syntax-check each infra/*.sh and demo/infra/*.sh script separately with bash -n
	@phase=check-shell; $(PHASE_TRAP); \
	shopt -s nullglob; \
	for dir in infra demo/infra; do \
		scripts=("$$dir"/*.sh); \
		if [ $${#scripts[@]} -eq 0 ]; then \
			echo "No shell scripts matched $$dir/*.sh." >&2; \
			exit 1; \
		fi; \
		for script in "$${scripts[@]}"; do \
			bash -n "$$script"; \
		done; \
	done

check-deploy: check-shell ## Syntax-check infra/*.sh and demo/infra/*.sh and run offline deploy-wrapper tests
	@phase="check-deploy (e2e)"; $(PHASE_TRAP); \
	cd e2e && \
		shopt -s nullglob && \
		files=() && \
		for f in tests/test_deploy*.py; do \
			case "$$f" in \
				tests/test_deployed*) ;; \
				*) files+=("$$f") ;; \
			esac; \
		done && \
		if [ $${#files[@]} -eq 0 ]; then \
			echo "No offline deploy tests matched e2e/tests/test_deploy*.py (excluding test_deployed*.py)." >&2; \
			exit 1; \
		fi && \
		uv run ruff check "$${files[@]}" $(INFRA_DEPLOY_PY) && \
		uv run ruff format --check "$${files[@]}" $(INFRA_DEPLOY_PY) && \
		uv run pytest -q -m "not integration and not deployed" "$${files[@]}"
	@phase="check-deploy (demo)"; $(PHASE_TRAP); \
	cd demo && \
		shopt -s nullglob && \
		files=() && \
		for f in tests/test_deploy*.py; do \
			case "$$f" in \
				tests/test_deployed*) ;; \
				*) files+=("$$f") ;; \
			esac; \
		done && \
		if [ $${#files[@]} -eq 0 ]; then \
			echo "No offline deploy tests matched demo/tests/test_deploy*.py (excluding test_deployed*.py)." >&2; \
			exit 1; \
		fi && \
		uv run ruff check "$${files[@]}" $(DEMO_INFRA_DEPLOY_PY) && \
		uv run ruff format --check "$${files[@]}" $(DEMO_INFRA_DEPLOY_PY) && \
		uv run pytest -q -m "not integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed" "$${files[@]}"

check-terraform: ## Format-check and validate all Terraform modules, examples, and live roots (needs provider download access)
	terraform fmt -check -recursive infra/terraform
	terraform fmt -check -recursive demo/infra/terraform
	for dir in \
		infra/terraform/modules/retcon \
		infra/terraform/modules/retcon-build \
		infra/terraform/examples/basic \
		infra/terraform/examples/private \
		infra/terraform/live/build \
		infra/terraform/live/runtime \
		demo/infra/terraform/live/support-portal \
		demo/infra/terraform/live/swarm-smoke; do \
		echo "==> terraform validate $${dir}"; \
		terraform -chdir="$${dir}" init -backend=false -input=false -no-color >/dev/null; \
		terraform -chdir="$${dir}" validate -no-color; \
	done

# Invoke the three integration phases inside one recipe so they stay sequential even under `make -j`.
check-integration: ## Run Go, Python, demo, and e2e integration tests sequentially in temporary Spanner DBs
	@phase=check-integration; $(PHASE_TRAP); \
	$(MAKE) --no-print-directory check-integration-core && \
	$(MAKE) --no-print-directory check-integration-demo && \
	$(MAKE) --no-print-directory check-integration-portal

check-integration-core: ## Phase 1: Go (-p 1), mcp/, and core e2e/ integration tests on generic fixture
	@phase=check-integration-core; $(PHASE_TRAP); \
	cd controlplane && \
		go run ./internal/testdb/withdb --secondary --extra-ddl ../controlplane/internal/testdb/testdata/generic_fixture.sql -- bash -euo pipefail -c ' \
			go test -v -p 1 -tags integration ./... && \
			(cd ../mcp && uv run pytest -q -m integration) && \
			(cd ../e2e && uv run pytest -q -m "integration and not deployed")'

check-integration-demo: ## Phase 2: demo/ swarm integration tests and multi-run isolation on support_swarm.sql
	@phase=check-integration-demo; $(PHASE_TRAP); \
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			cd ../demo && uv run pytest -q -m "integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed"'

check-integration-portal: ## Phase 3: demo/ Cloud Support Portal integration tests on layered portal fixture
	@phase=check-integration-portal; $(PHASE_TRAP); \
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql --extra-ddl ../demo/schema/support_portal.sql -- bash -euo pipefail -c ' \
			(cd ../demo && uv run pytest -q -m portal_integration)'

check-demo: ## Run M5.2 five PoC acceptance checks (real Gemini + real Spanner) in a fresh temporary DB
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			cd ../demo && uv run pytest -s -v -m demo'

smoke-deployed: ## Run generic deployed Cloud Run + Spanner smoke tests in e2e/ (no local binaries, no DB create/drop)
	cd e2e && uv run pytest -s -v -m deployed

smoke-demo-scripted: ## Run scripted deployed swarm smoke test in demo/ (no Gemini calls, no local binaries, no DB create/drop)
	cd demo && uv run pytest -s -v -m deployed

smoke-demo-gemini: ## Run opt-in real-Gemini deployed swarm smoke test in demo/ (requires RETCON_DEMO_ALLOW_PAID=true)
	cd demo && uv run pytest -s -v -m deployed_gemini

smoke-support-portal: ## Run deployed Cloud Support Portal smoke test
	cd demo && uv run pytest -s -v -m portal_deployed

portal-deploy: ## Deploy or update the isolated Cloud Support Portal stack
	./demo/infra/portal-deploy.sh

portal-pause: ## Pause the Cloud Support Portal schedules, queue, and intake
	./demo/infra/portal-teardown.sh --pause
