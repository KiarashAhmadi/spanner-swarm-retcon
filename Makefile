SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

# Fail closed before invoking any tool when a required directory is absent.
CHECK_REQUIRED_DIRS = for d in $(1); do if [ ! -d "$$d" ]; then echo "Error: required directory '$$d/' is missing." >&2; exit 1; fi; done

.PHONY: help dev-status dev-update dev-verify-main portal-deploy portal-pause

help: ## Show available targets
	@echo "Retcon workflow targets:"
	@echo ""
	@echo "Persistent dev stack workflow (D43; see demo/infra/README.md):"
	@echo "  make dev-status       Inspect dev stack ownership, inputs, baseline, and live state (read-only)"
	@echo "  make dev-update       Update changed images on the dev stack (no-op if current; pass DEV_ARGS=...)"
	@echo "  make dev-verify-main  Verify the live dev stack matches pushed GitHub main (catalog, seed, plan, running)"
	@echo ""
	@echo "Explicit portal rollout / pause targets:"
	@echo "  make portal-deploy    Deploy or update the isolated Cloud Support Portal stack"
	@echo "  make portal-pause     Pause the Cloud Support Portal schedules, queue, and intake"
	@echo ""
	@echo "For focused everyday checks, see e2e/README.md#running."

dev-status: ## Inspect the persistent dev stack without mutating it
	@$(call CHECK_REQUIRED_DIRS,demo)
	./demo/infra/portal-dev.sh status $(DEV_ARGS)

dev-update: ## Update changed images on the persistent dev stack (serialized; no silent full escalation)
	@$(call CHECK_REQUIRED_DIRS,demo)
	./demo/infra/portal-dev.sh update $(DEV_ARGS)

dev-verify-main: ## Verify the live persistent dev stack matches pushed GitHub main
	@$(call CHECK_REQUIRED_DIRS,demo)
	./demo/infra/portal-dev.sh verify-main $(DEV_ARGS)

portal-deploy: ## Deploy or update the isolated Cloud Support Portal stack
	@$(call CHECK_REQUIRED_DIRS,demo)
	./demo/infra/portal-deploy.sh

portal-pause: ## Pause the Cloud Support Portal schedules, queue, and intake
	@$(call CHECK_REQUIRED_DIRS,demo)
	./demo/infra/portal-teardown.sh --pause
