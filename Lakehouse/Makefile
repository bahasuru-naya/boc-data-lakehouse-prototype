# BOC Data Lakehouse - Makefile
.PHONY: up down status logs reset seed clean-landing help

help:
	@echo "BOC Data Lakehouse Targets:"
	@echo "  make up            Start all containers in detached mode"
	@echo "  make down          Stop all containers"
	@echo "  make status        Show running containers and memory usage"
	@echo "  make logs          Tail container logs"
	@echo "  make seed          Import datasources into Superset"
	@echo "  make reset         Stop containers and wipe volume data"
	@echo "  make clean-landing Clean landing zone files"

up:
	docker compose up -d
	@echo "Services started. View simulator at http://localhost:8090, Superset at http://localhost:8088"

down:
	docker compose down

status:
	docker compose ps
	docker stats --no-stream

logs:
	docker compose logs -f --tail=50

seed:
	docker exec -it superset superset import-datasources -p /app/pythonpath/datasources.yaml || true

reset:
	docker compose down -v
	rm -rf volumes/landing/* volumes/minio/* volumes/postgres/* || true
	docker compose up -d

clean-landing:
	find volumes/landing -type f -delete 2>/dev/null || true
