.PHONY: up down logs ps test lint smoke produce-1k produce-5k produce-10k stats batch-baseline evaluate benchmark-dry benchmark-docker

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100 spark api

ps:
	docker compose ps

test:
	python -m pytest -v

lint:
	python -m ruff check .

smoke:
	python scripts/smoke_check.py --base-url http://localhost:8000

produce-1k:
	docker compose run --rm producer python -u -m producer.producer --rate 1000 --duration 120

produce-5k:
	docker compose run --rm producer python -u -m producer.producer --rate 5000 --duration 120

produce-10k:
	docker compose run --rm producer python -u -m producer.producer --rate 10000 --duration 120 --events-out-path /evaluation/events.jsonl

stats:
	curl -s http://localhost:8000/stats | python -m json.tool

batch-baseline:
	docker compose exec spark /opt/spark/bin/spark-submit --master local[*] /app/spark_jobs/batch_baseline.py --events-path /evaluation/events.jsonl --output-path /evaluation/batch_results.json --engine spark

evaluate:
	python -m evaluation.evaluate --ground-truth evaluation/ground_truth.jsonl --streaming-metrics evaluation/streaming_metrics.jsonl --batch-results evaluation/batch_results.json

benchmark-dry:
	python -m evaluation.benchmark --mode dry-run --rates 1000 5000 10000 --duration 5 --output-md evaluation/RESULTS_DRY_RUN.md

benchmark-docker:
	python -m evaluation.benchmark --mode docker --rates 1000 5000 10000 --duration 120 --output-md evaluation/RESULTS.md
