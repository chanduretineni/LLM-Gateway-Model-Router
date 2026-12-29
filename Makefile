.PHONY: install lint format typecheck test-unit test-int test-chaos infra-up up down migrate seed demo bench-1 bench-2 bench-3 bench-smoke

install:
	uv sync --all-groups

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff check --fix .
	uv run ruff format .

typecheck:
	uv run mypy

test-unit:
	uv run pytest tests/unit -v

test-int:
	uv run pytest tests/integration -m integration -v

test-chaos:
	uv run pytest tests/chaos -m chaos -v

infra-up:
	docker compose up -d --wait postgres redis qdrant redpanda && docker compose run --rm redpanda-init

up:
	docker compose up -d --build

down:
	docker compose down -v

migrate:
	uv run alembic upgrade head

seed:
	uv run python -m llmgw.shared.db.seed

demo:
	uv run python scripts/demo.py

bench-1:
	@echo "bench-1: implemented in P3-T07"

bench-2:
	@echo "bench-2: implemented in P3-T07"

bench-3:
	@echo "bench-3: implemented in P3-T07"

bench-smoke:
	@echo "bench-smoke: implemented in P3-T07"
