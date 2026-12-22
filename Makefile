.PHONY: help up down test verify recovery benchmark

help:
	@echo "up         Start the pipeline in the background"
	@echo "down       Stop containers and keep their volumes"
	@echo "test       Run the service-free unit tests with coverage"
	@echo "verify     Compare the current replay and PostgreSQL"
	@echo "recovery   Compare clean and interrupted trials"
	@echo "benchmark  Measure throughput at two batch sizes"

up:
	docker compose up --build -d

down:
	docker compose down

test:
	uv run --locked pytest --cov --cov-report=term-missing tests/unit

verify:
	docker compose run --rm --build verify

recovery:
	docker compose run --rm --build verify /app/.venv/bin/python experiment.py

benchmark:
	docker compose run --rm --build verify /app/.venv/bin/python experiment.py benchmark
