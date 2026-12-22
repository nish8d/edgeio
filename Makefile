.PHONY: up-sim down-sim logs-sim psql-sim topics-sim sim-config test-site up up-tailnet agent-image down logs test test-int lint fmt psql topics schema openapi dev-api dev-dashboard

up:
	docker compose up -d --build

up-tailnet:
	TAILSCALE_IP=$$(tailscale ip -4) docker compose -f docker-compose.yml -f docker-compose.tailscale.yml up -d --build

agent-image:
	docker build -f docker/agent.Dockerfile -t edgeio/agent:dev .

down:
	docker compose down

# The simulated stack. -p keeps it apart from the real one even if COMPOSE_PROJECT_NAME is set, and
# env -u and --env-file /dev/null keep a deployment's password and .env out of it.
SIM = env -u POSTGRES_PASSWORD docker compose --env-file /dev/null -p edgeio-sim -f docker-compose.yml -f docker-compose.sim.yml

up-sim:
	$(SIM) up -d --build

down-sim:
	$(SIM) down

logs-sim:
	$(SIM) logs -f $(s)

psql-sim:
	$(SIM) exec timescaledb psql -U edgeio -d edgeio

topics-sim:
	$(SIM) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe
	$(SIM) exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group edgeio-worker

sim-config:
	@$(SIM) config --format json

logs:
	docker compose logs -f $(s)

test: test-site
	uv run pytest
	npm --prefix dashboard test

test-site:
	node --test site/tests/*.test.js
	uv run python site/tests/make_cases.py | diff -u site/tests/cases.json -

test-int:
	uv run pytest tests/integration

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy contracts/edgeio_contracts worker/edgeio_worker api/edgeio_api agent/edgeio_agent simulator/edgeio_simulator
	npm --prefix dashboard run lint

fmt:
	uv run ruff format .
	uv run ruff check --fix .
	npm --prefix dashboard run format

psql:
	docker compose exec timescaledb psql -U edgeio -d edgeio

topics:
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
	docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group edgeio-worker

schema:
	uv run python -m edgeio_contracts.export_schema > contracts/health.schema.json

openapi:
	uv run python -m edgeio_api.export_openapi > dashboard/openapi.json
	@if [ -d dashboard/node_modules ]; then npm --prefix dashboard run gen:api; fi

dev-api:
	uv run python -m edgeio_api

dev-dashboard:
	npm --prefix dashboard run dev
