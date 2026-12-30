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

PLATFORM_REQUIRED_DIRS := controlplane dashboard mcp e2e infra schema
DEMO_REQUIRED_DIRS := demo
REPO_REQUIRED_DIRS := repo_checks

PLATFORM_TF_ROOTS := \
	infra/terraform/modules/retcon \
	infra/terraform/modules/retcon-build \
	infra/terraform/examples/basic \
	infra/terraform/examples/private \
	infra/terraform/live/build \
	infra/terraform/live/runtime

DEMO_TF_ROOTS := \
	demo/infra/terraform/live/support-portal \
	demo/infra/terraform/live/swarm-smoke

# Fail closed before invoking any tool when a required tree or Terraform root is absent.
CHECK_REQUIRED_DIRS = for d in $(1); do if [ ! -d "$$d" ]; then echo "Error: required directory '$$d/' is missing." >&2; exit 1; fi; done

# Validate Terraform roots with isolated per-root TF_DATA_DIR so cached backend pointers stay untouched.
# Wrapped in a subshell so its EXIT trap never overwrites PHASE_TRAP.
VALIDATE_TF_ROOTS = ( tf_tmp="$$(mktemp -d)"; trap 'rm -rf "$$tf_tmp"' EXIT; idx=0; for dir in $(1); do idx=$$((idx + 1)); echo "==> terraform validate $$dir"; TF_DATA_DIR="$$tf_tmp/root-$$idx" terraform -chdir="$$dir" init -backend=false -input=false -no-color >/dev/null; TF_DATA_DIR="$$tf_tmp/root-$$idx" terraform -chdir="$$dir" validate -no-color; done )

# Report phase start, outcome, and elapsed wall seconds without weakening -euo pipefail.
PHASE_TRAP = start=$$SECONDS; trap 'rc=$$?; elapsed=$$((SECONDS - start)); if [ "$$rc" -eq 0 ]; then echo "==> $$phase: OK ($${elapsed}s)"; else echo "==> $$phase: FAILED (exit $$rc, $${elapsed}s)" >&2; fi' EXIT; echo "==> $$phase"

.PHONY: help check check-platform _check-platform-run check-demo-offline _check-demo-offline-run check-repo check-repo-tests check-go check-python check-python-platform check-python-demo check-dashboard check-dashboard-go check-web check-portal-app check-portal-go check-portal-web check-portal check-shell check-shell-platform check-shell-demo check-deploy check-deploy-platform check-deploy-demo check-terraform check-terraform-platform check-terraform-demo check-integration check-integration-platform check-integration-demo check-integration-swarm check-integration-portal check-demo smoke-deployed smoke-demo-scripted smoke-demo-gemini smoke-support-portal portal-deploy portal-pause

help: ## Show available targets
	@echo "Retcon workflow targets:"
	@echo ""
	@echo "Mandatory full gates (run before commit / task completion; require full checkout):"
	@echo "  make check                       Run check-platform, check-demo-offline, and check-repo (supports make -j2 check)"
	@echo "  make check-integration           Run check-integration-platform then check-integration-demo sequentially (serial under -j)"
	@echo "  make check-terraform             Run check-terraform-platform and check-terraform-demo (all 8 roots, isolated TF_DATA_DIR)"
	@echo ""
	@echo "Split platform / demo / repository gates:"
	@echo "  make check-platform              Run all offline platform checks without touching demo/ or repo_checks/ (supports -j2)"
	@echo "  make check-demo-offline          Run all offline demo checks (Python, portal app, demo shell scripts; supports -j2)"
	@echo "  make check-repo                  Run repository-only tests (check-repo-tests) plus the disposable no-demo platform checkout check"
	@echo "  make check-repo-tests            Run ruff and pytest on repo_checks/ (Markdown/link and static boundary checks)"
	@echo "  make check-terraform-platform    Run terraform fmt -check, init -backend=false, and validate across the 6 infra/terraform/ roots"
	@echo "  make check-terraform-demo        Run terraform fmt -check, init -backend=false, and validate across the 2 demo/infra/terraform/ roots"
	@echo "  make check-integration-platform  Phase 1: Go (-p 1), mcp/, and core e2e/ integration tests on --secondary generic fixture"
	@echo "  make check-integration-demo      Phases 2-3: check-integration-swarm then check-integration-portal sequentially (serial under -j)"
	@echo "  make check-integration-swarm     Phase 2: demo/ swarm integration tests and multi-run isolation on support_swarm.sql"
	@echo "  make check-integration-portal    Phase 3: demo/ portal_integration on layered support_swarm.sql + support_portal.sql fixture"
	@echo ""
	@echo "Focused iteration targets (do not replace mandatory full gates):"
	@echo "  make check-go                    Run gofmt, go mod tidy -diff, go vet (incl. integration tag), go build, staticcheck, deadcode, and go test in controlplane/"
	@echo "  make check-python                Run check-python-platform, check-python-demo, and check-repo-tests sequentially"
	@echo "  make check-python-platform       Run ruff and offline pytest in mcp/ and e2e/ (plus ruff on infra/deploy_*.py)"
	@echo "  make check-python-demo           Run ruff and offline pytest in demo/"
	@echo "  make check-dashboard             Run check-dashboard-go and check-web (offline)"
	@echo "  make check-dashboard-go          Run gofmt/mod tidy/vet/build/staticcheck/deadcode/test in dashboard/"
	@echo "  make check-web                   Run typecheck, Vite build (dist/), and Vitest in dashboard/web/"
	@echo "  make check-portal-app            Run check-portal-go and check-portal-web (offline)"
	@echo "  make check-portal-go             Run gofmt/mod tidy/vet/build/staticcheck/deadcode/test in demo/portal/"
	@echo "  make check-portal-web            Run typecheck, Vite build (dist/), Vitest in demo/portal/web/, and broken-portal TS isolation check"
	@echo "  make check-portal                Run ruff and offline portal pytest (tests/test_portal_offline.py) in demo/"
	@echo "  make check-shell                 Run check-shell-platform and check-shell-demo (bash -n per script)"
	@echo "  make check-shell-platform        Syntax-check each infra/*.sh script separately with bash -n"
	@echo "  make check-shell-demo            Syntax-check each demo/infra/*.sh script separately with bash -n"
	@echo "  make check-deploy                Run check-deploy-platform and check-deploy-demo"
	@echo "  make check-deploy-platform       Run check-shell-platform, ruff on infra/deploy_*.py, and e2e/tests/test_deploy*.py"
	@echo "  make check-deploy-demo           Run check-shell-demo, ruff on demo/infra/portal_*.py, and demo/tests/test_deploy*.py"
	@echo ""
	@echo "Explicit paid / deployed / rollout targets:"
	@echo "  make check-demo                  Run the M5.2 five PoC acceptance checks with real Gemini and real Spanner"
	@echo "  make smoke-deployed              Run the generic deployed Cloud Run + Spanner smoke tests in e2e/"
	@echo "  make smoke-demo-scripted         Run the required scripted deployed swarm smoke test in demo/ (no Gemini calls)"
	@echo "  make smoke-demo-gemini           Run the opt-in real-Gemini deployed swarm smoke test in demo/ (requires RETCON_DEMO_ALLOW_PAID=true)"
	@echo "  make smoke-support-portal        Run the deployed Cloud Support Portal smoke test"
	@echo "  make portal-deploy               Deploy or update the isolated Cloud Support Portal stack"
	@echo "  make portal-pause                Pause the Cloud Support Portal schedules, queue, and intake"

# check-platform and check-demo-offline have no shared writes (safe with `make -j2 check`).
# check-repo runs strictly afterwards so e2e/.venv never contends with check-python-platform.
# Do not run overlapping focused targets (e.g. check-portal or check-deploy) alongside check-python under -j.
check: ## Run all offline platform, demo, and repository checks
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS) $(REPO_REQUIRED_DIRS))
	@$(MAKE) --no-print-directory check-platform check-demo-offline
	@$(MAKE) --no-print-directory check-repo

check-platform: ## Run all offline platform checks without touching demo/ or repo_checks/
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS))
	@$(MAKE) --no-print-directory _check-platform-run

_check-platform-run: check-go check-python-platform check-dashboard check-shell-platform

check-demo-offline: ## Run all offline demo checks (Python, portal app, demo shell scripts)
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS))
	@$(MAKE) --no-print-directory _check-demo-offline-run

_check-demo-offline-run: check-python-demo check-portal-app check-shell-demo

check-repo-tests: ## Run repository-only Python lint, Markdown/link checks, and static boundary tests
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS) $(REPO_REQUIRED_DIRS))
	@phase=check-repo-tests; $(PHASE_TRAP); \
	cd e2e && \
		uv run ruff check $(REPO_CHECKS_DIR) && \
		uv run ruff format --check $(REPO_CHECKS_DIR) && \
		uv run pytest -q --strict-markers --noconftest $(REPO_CHECKS_DIR)

check-repo: ## Run repository-only tests and the disposable no-demo platform checkout check
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS) $(REPO_REQUIRED_DIRS))
	@$(MAKE) --no-print-directory check-repo-tests
	@phase="check-repo (disposable platform checkout)"; $(PHASE_TRAP); \
	python3 repo_checks/verify_platform_checkout.py

check-go: ## Verify Go formatting, module tidiness, vet, build, staticcheck, dead code, and unit tests
	@$(call CHECK_REQUIRED_DIRS,controlplane)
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

check-python-platform: ## Verify Python lint, formatting, and offline tests in mcp/ and e2e/ (plus infra/deploy_*.py)
	@$(call CHECK_REQUIRED_DIRS,mcp e2e infra)
	@phase="check-python (mcp)"; $(PHASE_TRAP); \
	cd mcp && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q --strict-markers -m "not integration"
	@phase="check-python (e2e)"; $(PHASE_TRAP); \
	cd e2e && \
		uv run ruff check . $(INFRA_DEPLOY_PY) && \
		uv run ruff format --check . $(INFRA_DEPLOY_PY) && \
		uv run pytest -q --strict-markers -m "not integration and not deployed"

check-python-demo: ## Verify Python lint, formatting, and offline tests in demo/
	@$(call CHECK_REQUIRED_DIRS,demo)
	@phase="check-python (demo)"; $(PHASE_TRAP); \
	cd demo && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q --strict-markers -m "not integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed"

check-python: ## Verify Python lint, formatting, and offline tests across platform, demo, and repo_checks/
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS) $(REPO_REQUIRED_DIRS))
	@$(MAKE) --no-print-directory check-python-platform && \
	$(MAKE) --no-print-directory check-python-demo && \
	$(MAKE) --no-print-directory check-repo-tests

check-dashboard: check-dashboard-go check-web ## Verify dashboard Go proxy and React frontend (offline; requires dashboard/web/node_modules)

check-dashboard-go: ## Verify dashboard Go proxy (offline)
	@$(call CHECK_REQUIRED_DIRS,dashboard)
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
	@$(call CHECK_REQUIRED_DIRS,dashboard/web)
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
	@$(call CHECK_REQUIRED_DIRS,demo/portal)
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
	@$(call CHECK_REQUIRED_DIRS,demo/portal/web dashboard/web)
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
	@$(call CHECK_REQUIRED_DIRS,demo)
	@phase=check-portal; $(PHASE_TRAP); \
	cd demo && \
		uv run ruff check . && \
		uv run ruff format --check . && \
		uv run pytest -q --strict-markers -m "not integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed" tests/test_portal_offline.py

check-shell-platform: ## Syntax-check each infra/*.sh script separately with bash -n
	@$(call CHECK_REQUIRED_DIRS,infra)
	@phase=check-shell-platform; $(PHASE_TRAP); \
	shopt -s nullglob; \
	scripts=(infra/*.sh); \
	if [ $${#scripts[@]} -eq 0 ]; then \
		echo "No shell scripts matched infra/*.sh." >&2; \
		exit 1; \
	fi; \
	for script in "$${scripts[@]}"; do \
		bash -n "$$script"; \
	done

check-shell-demo: ## Syntax-check each demo/infra/*.sh script separately with bash -n
	@$(call CHECK_REQUIRED_DIRS,demo/infra)
	@phase=check-shell-demo; $(PHASE_TRAP); \
	shopt -s nullglob; \
	scripts=(demo/infra/*.sh); \
	if [ $${#scripts[@]} -eq 0 ]; then \
		echo "No shell scripts matched demo/infra/*.sh." >&2; \
		exit 1; \
	fi; \
	for script in "$${scripts[@]}"; do \
		bash -n "$$script"; \
	done

check-shell: ## Syntax-check each infra/*.sh and demo/infra/*.sh script separately with bash -n
	@$(call CHECK_REQUIRED_DIRS,infra demo/infra)
	@$(MAKE) --no-print-directory check-shell-platform && \
	$(MAKE) --no-print-directory check-shell-demo

check-deploy-platform: ## Syntax-check infra/*.sh and run offline platform deploy-wrapper tests
	@$(call CHECK_REQUIRED_DIRS,infra e2e)
	@$(MAKE) --no-print-directory check-shell-platform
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
		uv run pytest -q --strict-markers -m "not integration and not deployed" "$${files[@]}"

check-deploy-demo: ## Syntax-check demo/infra/*.sh and run offline demo deploy-wrapper tests
	@$(call CHECK_REQUIRED_DIRS,demo/infra demo)
	@$(MAKE) --no-print-directory check-shell-demo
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
		uv run pytest -q --strict-markers -m "not integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed" "$${files[@]}"

check-deploy: ## Syntax-check infra/*.sh and demo/infra/*.sh and run offline deploy-wrapper tests
	@$(call CHECK_REQUIRED_DIRS,infra e2e demo/infra demo)
	@$(MAKE) --no-print-directory check-deploy-platform && \
	$(MAKE) --no-print-directory check-deploy-demo

check-terraform-platform: ## Format-check and validate the 6 platform Terraform roots using isolated TF_DATA_DIR
	@$(call CHECK_REQUIRED_DIRS,infra/terraform $(PLATFORM_TF_ROOTS))
	@phase=check-terraform-platform; $(PHASE_TRAP); \
	terraform fmt -check -recursive infra/terraform && \
	$(call VALIDATE_TF_ROOTS,$(PLATFORM_TF_ROOTS))

check-terraform-demo: ## Format-check and validate the 2 demo Terraform roots using isolated TF_DATA_DIR
	@$(call CHECK_REQUIRED_DIRS,infra/terraform/modules/retcon demo/infra/terraform $(DEMO_TF_ROOTS))
	@phase=check-terraform-demo; $(PHASE_TRAP); \
	terraform fmt -check -recursive demo/infra/terraform && \
	$(call VALIDATE_TF_ROOTS,$(DEMO_TF_ROOTS))

check-terraform: ## Format-check and validate all 8 Terraform roots using isolated per-root TF_DATA_DIR
	@$(call CHECK_REQUIRED_DIRS,infra/terraform demo/infra/terraform $(PLATFORM_TF_ROOTS) $(DEMO_TF_ROOTS))
	@phase=check-terraform; $(PHASE_TRAP); \
	$(MAKE) --no-print-directory check-terraform-platform && \
	$(MAKE) --no-print-directory check-terraform-demo

# Invoke integration phases inside one recipe so they stay sequential even under `make -j`.
check-integration: ## Run platform and demo integration tests sequentially in temporary Spanner DBs
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS))
	@phase=check-integration; $(PHASE_TRAP); \
	$(MAKE) --no-print-directory check-integration-platform && \
	$(MAKE) --no-print-directory check-integration-demo

check-integration-platform: ## Phase 1: Go (-p 1), mcp/, and core e2e/ integration tests on generic fixture
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS))
	@phase=check-integration-platform; $(PHASE_TRAP); \
	cd controlplane && \
		go run ./internal/testdb/withdb --secondary --extra-ddl ../controlplane/internal/testdb/testdata/generic_fixture.sql -- bash -euo pipefail -c ' \
			go test -v -p 1 -tags integration ./... && \
			(cd ../mcp && uv run pytest -q --strict-markers -m integration) && \
			(cd ../e2e && uv run pytest -q --strict-markers -m "integration and not deployed")'

check-integration-demo: ## Phases 2-3: demo/ swarm and portal integration tests sequentially in temporary Spanner DBs
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS))
	@phase=check-integration-demo; $(PHASE_TRAP); \
	$(MAKE) --no-print-directory check-integration-swarm && \
	$(MAKE) --no-print-directory check-integration-portal

check-integration-swarm: ## Phase 2: demo/ swarm integration tests and multi-run isolation on support_swarm.sql
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS))
	@phase=check-integration-swarm; $(PHASE_TRAP); \
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			cd ../demo && uv run pytest -q --strict-markers -m "integration and not portal_integration and not demo and not deployed and not deployed_gemini and not portal_deployed"'

check-integration-portal: ## Phase 3: demo/ Cloud Support Portal integration tests on layered portal fixture
	@$(call CHECK_REQUIRED_DIRS,$(PLATFORM_REQUIRED_DIRS) $(DEMO_REQUIRED_DIRS))
	@phase=check-integration-portal; $(PHASE_TRAP); \
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql --extra-ddl ../demo/schema/support_portal.sql -- bash -euo pipefail -c ' \
			(cd ../demo && uv run pytest -q --strict-markers -m portal_integration)'

check-demo: ## Run M5.2 five PoC acceptance checks (real Gemini + real Spanner) in a fresh temporary DB
	@$(call CHECK_REQUIRED_DIRS,controlplane demo)
	cd controlplane && \
		go run ./internal/testdb/withdb --extra-ddl ../demo/schema/support_swarm.sql -- bash -euo pipefail -c ' \
			cd ../demo && uv run pytest -s -v --strict-markers -m demo'

smoke-deployed: ## Run generic deployed Cloud Run + Spanner smoke tests in e2e/ (no local binaries, no DB create/drop)
	@$(call CHECK_REQUIRED_DIRS,e2e)
	cd e2e && uv run pytest -s -v -m deployed

smoke-demo-scripted: ## Run scripted deployed swarm smoke test in demo/ (no Gemini calls, no local binaries, no DB create/drop)
	@$(call CHECK_REQUIRED_DIRS,demo)
	cd demo && uv run pytest -s -v -m deployed

smoke-demo-gemini: ## Run opt-in real-Gemini deployed swarm smoke test in demo/ (requires RETCON_DEMO_ALLOW_PAID=true)
	@$(call CHECK_REQUIRED_DIRS,demo)
	cd demo && uv run pytest -s -v -m deployed_gemini

smoke-support-portal: ## Run deployed Cloud Support Portal smoke test
	@$(call CHECK_REQUIRED_DIRS,demo)
	cd demo && uv run pytest -s -v -m portal_deployed

portal-deploy: ## Deploy or update the isolated Cloud Support Portal stack
	@$(call CHECK_REQUIRED_DIRS,demo)
	./demo/infra/portal-deploy.sh

portal-pause: ## Pause the Cloud Support Portal schedules, queue, and intake
	@$(call CHECK_REQUIRED_DIRS,demo)
	./demo/infra/portal-teardown.sh --pause
