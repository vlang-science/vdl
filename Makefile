V ?= v
VMODULES_PARENT := $(abspath $(CURDIR)/..)

.PHONY: help test test-prod fmt fmt-verify check-md audit-docs danger-test bench

help:
	@echo "VDL targets:"
	@echo "  make test         Run sequential package tests and examples"
	@echo "  make test-prod    Run sequential tests and examples with -prod"
	@echo "  make fmt-verify   Verify V formatting from VMODULES parent"
	@echo "  make check-md     Check Markdown formatting and README examples"
	@echo "  make audit-docs   Verify 100% public V doc comment coverage"
	@echo "  make danger-test  Run DangerJS unit tests"
	@echo "  make bench        Run single-core -prod benchmark vs Python"

test:
	cd "$(VMODULES_PARENT)" && ./vdl/bin/test

test-prod:
	cd "$(VMODULES_PARENT)" && ./vdl/bin/test --prod

fmt:
	cd "$(VMODULES_PARENT)" && VJOBS=1 $(V) -no-parallel -cc gcc fmt -w ./vdl

fmt-verify:
	cd "$(VMODULES_PARENT)" && VJOBS=1 $(V) -no-parallel -cc gcc fmt -verify ./vdl

check-md:
	cd "$(VMODULES_PARENT)" && VJOBS=1 $(V) -no-parallel -cc gcc check-md -hide-warnings ./vdl

audit-docs:
	$(V) run tools/audit_public_docs.vsh --root . --summary

danger-test:
	node --test .github/danger/dangerfile.test.mjs

bench:
	$(V) run benchmarks/run_benchmarks.vsh
