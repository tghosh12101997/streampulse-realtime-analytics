.PHONY: up down init-db producer consumer api dashboard dbt-run test logs

up:
	docker compose up -d

down:
	docker compose down -v

init-db:
	python scripts/init_clickhouse.py

producer:
	python services/event-simulator/producer.py --events-per-second 100

consumer:
	python services/stream-consumer/consumer.py

api:
	uvicorn services.backend_api.app.main:app --reload --host 0.0.0.0 --port 8000

dashboard:
	streamlit run dashboard/app.py

dbt-run:
	cd dbt && dbt run --profiles-dir .

test:
	pytest -q

logs:
	docker compose logs -f
