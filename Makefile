setup:
	pip install -r requirements-local.txt
test:
	python -m pytest -q
verify: test
	python local/run_e2e.py
	python local/platform_run.py

serve:
	python local/assistant.py
