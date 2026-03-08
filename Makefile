.PHONY: up down restart logs topics ps clean simulate backend frontend help

# ── Infrastructure ──────────────────────────────────────────────────────────

up:
	@echo "Starting F1 Intelligence Engine infrastructure..."
	docker compose up -d
	@echo "Waiting for services to be healthy..."
	@sleep 5
	@$(MAKE) ps

down:
	@echo "Stopping all services..."
	docker compose down

restart:
	@$(MAKE) down
	@$(MAKE) up

logs:
	docker compose logs -f

logs-%:
	docker compose logs -f $*

ps:
	docker compose ps

clean:
	@echo "Removing all containers, volumes, and networks..."
	docker compose down -v --remove-orphans

# ── Kafka ────────────────────────────────────────────────────────────────────

topics:
	@echo "Listing Kafka topics:"
	docker exec f1-kafka kafka-topics --bootstrap-server localhost:9092 --list

topics-describe:
	docker exec f1-kafka kafka-topics --bootstrap-server localhost:9092 --describe

consume-%:
	@echo "Consuming from topic: $*"
	docker exec -it f1-kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic $* \
		--from-beginning \
		--max-messages 10

# ── Application ──────────────────────────────────────────────────────────────

simulate:
	@echo "Starting race simulation producer..."
	cd producer && python simulate_producer.py

producer:
	@echo "Starting FastF1 live producer..."
	cd producer && python f1_producer.py

backend:
	@echo "Starting FastAPI backend..."
	cd backend && uvicorn main:app --reload --port 8000

frontend:
	@echo "Starting React frontend..."
	cd frontend && npm run dev

# ── Help ─────────────────────────────────────────────────────────────────────

help:
	@echo ""
	@echo "F1 Race Intelligence Engine — Makefile Commands"
	@echo "================================================"
	@echo ""
	@echo "Infrastructure:"
	@echo "  make up              Start all Docker services"
	@echo "  make down            Stop all Docker services"
	@echo "  make restart         Restart all services"
	@echo "  make logs            Tail all service logs"
	@echo "  make logs-kafka      Tail a specific service log (e.g. kafka)"
	@echo "  make ps              Show service status"
	@echo "  make clean           Remove containers + volumes (destructive)"
	@echo ""
	@echo "Kafka:"
	@echo "  make topics          List all Kafka topics"
	@echo "  make topics-describe Describe all topics in detail"
	@echo "  make consume-f1.lap_events  Consume messages from a topic"
	@echo ""
	@echo "Application:"
	@echo "  make simulate        Run simulated race producer"
	@echo "  make producer        Run live FastF1 producer"
	@echo "  make backend         Start FastAPI backend"
	@echo "  make frontend        Start React frontend dev server"
	@echo ""
	@echo "UIs:"
	@echo "  Kafka UI:        http://localhost:8080"
	@echo "  Redis Commander: http://localhost:8081"
	@echo "  Flink Dashboard: http://localhost:8082"
	@echo "  App Dashboard:   http://localhost:5173"
	@echo "  Backend API:     http://localhost:8000/docs"
	@echo ""
