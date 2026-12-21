.PHONY: up down ps logs stats contracts dbt maintenance pipeline

up:
	docker compose up -d

down:
	docker compose down

ps:
	docker compose ps -a

logs:
	docker compose logs -f --tail=100

stats:
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"

contracts:
	uv run --group soda python scripts/fase3_contracts.py

dbt:
	uv run --env-file .env --group dbt dbt build --project-dir transform --profiles-dir transform

maintenance:
	uv run python scripts/fase5_maintenance.py

pipeline:
	uv run python scripts/oltp_generator.py --batches 2 --interval 5
	sleep 5
	$(MAKE) contracts
	$(MAKE) dbt
	$(MAKE) maintenance
