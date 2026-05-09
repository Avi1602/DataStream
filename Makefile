.PHONY: up down restart logs producer consumer dashboard test lint clean demo

up:
	docker-compose up -d
	@echo "Infrastructure started. Waiting for services..."
	@sleep 10
	@echo "Ready!"

down:
	docker-compose down -v

restart:
	docker-compose restart

logs:
	docker-compose logs -f

producer:
	python -m producer.main

consumer:
	python -m consumer.main

dashboard:
	streamlit run dashboard/app.py --server.port 8501

test:
	pytest tests/ -v --tb=short --cov=producer --cov=consumer --cov-report=term-missing

lint:
	ruff check .
	black --check .
	mypy producer/ consumer/ --ignore-missing-imports

format:
	black .
	ruff check --fix .

clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	rm -rf .pytest_cache htmlcov .coverage

demo: up
	@echo "Starting producer in background..."
	python -m producer.main &
	@sleep 3
	@echo "Starting consumer in background..."
	python -m consumer.main &
	@sleep 2
	@echo "Launching dashboard..."
	streamlit run dashboard/app.py
