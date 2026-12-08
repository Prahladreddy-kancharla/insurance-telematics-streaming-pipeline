.PHONY: setup run test lint kafka-up kafka-down stream clean

setup:
	pip install -r requirements.txt

run:            ## full pipeline on local files
	./scripts/run_pipeline.sh

test:
	pytest -q

lint:
	ruff check src tests airflow

kafka-up:       ## start Kafka + Kafka UI (http://localhost:8080)
	docker compose up -d

kafka-down:
	docker compose down -v

stream:         ## produce to Kafka, then keep bronze + silver running
	PYTHONPATH=src SOURCE=kafka python -m telematics.producer --sink kafka --drivers 50 --days 1
	PYTHONPATH=src SOURCE=kafka python -m telematics.jobs.bronze_ingest --continuous &
	PYTHONPATH=src python -m telematics.jobs.silver_transform --continuous

clean:
	rm -rf data dbt/target dbt/logs spark-warehouse
