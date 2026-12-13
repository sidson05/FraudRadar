.PHONY: up down logs ps test smoke produce-1k produce-5k produce-10k stats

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
