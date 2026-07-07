.PHONY: install test lint run clean

install:
	pip install -r requirements-dev.txt

test:
	pytest tests/ -v

lint:
	ruff check src/ dags/ tests/

run:  ## run the full pipeline once (offline demo mode: make run OFFLINE=1)
	python -m src.pipeline

clean:
	rm -rf data/bronze data/silver data/gold
