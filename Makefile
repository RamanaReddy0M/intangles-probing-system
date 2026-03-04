.PHONY: setup run docker-up docker-down clean compile redis-flush db-reset

# Install Maven dependencies and start Kafka (Zookeeper + Kafka + Kafka UI)
setup: docker-up
	mvn -q dependency:resolve

# Start the Spring Boot application (requires Kafka on localhost:9092)
run:
	mvn spring-boot:run

# Start Kafka stack in the background (Zookeeper, Kafka on :9092, Kafka UI on :8090)
docker-up:
	docker compose up -d

# Stop Kafka stack
docker-down:
	docker compose down

# Clean build artifacts
clean:
	mvn -q clean

# Compile only (no run)
compile:
	mvn -q compile

# Flush all Redis keys (clears device state)
redis-flush:
	docker compose exec redis redis-cli FLUSHALL

# Reset PostgreSQL qualified_events table
db-reset:
	docker compose exec postgres psql -U intangles -d intangles -c "TRUNCATE qualified_events RESTART IDENTITY;"
