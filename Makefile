.PHONY: help fixtures demo eval lock lint deps-check ci clean

PY ?= python3
CONTRACT = contracts/learner_events.yml
BASELINE = data/baseline.jsonl

help:
	@echo "  make fixtures    build data/ — baseline, a clean batch, a broken one"
	@echo "  make demo        run the check on both batches"
	@echo "  make eval        detection, false positives, benign cases, blind spots"
	@echo "  make lock        relock eval/baseline.json"
	@echo "  make deps-check  assert drift/ imports nothing outside the stdlib"
	@echo "  make lint        ruff"
	@echo "  make ci          everything CI runs"

fixtures:
	$(PY) eval/fixtures.py

demo: fixtures
	@echo "--- clean batch: expect exit 0"
	@$(PY) drift/cli.py --contract $(CONTRACT) --batch data/2026-11-25.csv \
		--run-date 2026-11-25 --baseline $(BASELINE)
	@echo "--- broken batch: expect exit 1"
	@! $(PY) drift/cli.py --contract $(CONTRACT) --batch data/2026-11-25-broken.csv \
		--run-date 2026-11-25 --baseline $(BASELINE)

eval:
	$(PY) eval/cases.py

lock:
	$(PY) eval/cases.py --write

deps-check:
	@$(PY) -c "import sys; sys.path.insert(0,'drift'); \
	import contract, baseline, checks, cli; \
	ours={'contract','baseline','checks','cli','sitecustomize'}; \
	bad=[m for m in sorted(sys.modules) if '.' not in m \
	     and m not in sys.stdlib_module_names and m not in ours \
	     and not m.startswith('_')]; \
	print('third-party imports:', bad or 'none'); \
	sys.exit(1 if bad else 0)"

lint:
	ruff check drift eval

ci: deps-check lint
	$(PY) eval/cases.py --check
	$(MAKE) demo
	$(PY) -c "import yaml; yaml.safe_load(open('observability/drift.rules.yml')); print('rules yaml ok')"

clean:
	rm -rf data __pycache__ drift/__pycache__ eval/__pycache__
