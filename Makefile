.PHONY: configure up down init training demo simulator dashboard logs health test backup
configure:
	python3 scripts/configure.py
up:
	docker compose up -d --build
# Stop services while retaining every persistent volume.
down:
	docker compose down
init:
	docker compose run --rm init
training:
	docker compose run --rm training
# Demo uses a separate project and separate volumes. Never use for real decisions.
demo:
	docker compose -p fraud-demo up -d --build postgres kafka spark-master spark-worker init
	docker compose -p fraud-demo run --rm seed
	ALLOW_SYNTHETIC_MODEL=true docker compose -p fraud-demo --profile demo --profile ops up -d
simulator:
	docker compose -p fraud-demo up simulator
dashboard:
	docker compose --profile ops up -d dashboard grafana
logs:
	docker compose logs -f --tail=100
health:
	docker compose ps
test:
	python3 -m pytest -q
backup:
	python3 scripts/backup.py
