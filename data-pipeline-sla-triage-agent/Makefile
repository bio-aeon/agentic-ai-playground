PROJECT_DIR := $(shell dirname $(realpath $(lastword $(MAKEFILE_LIST))))
FLINK_JAR := $(PROJECT_DIR)/flink-jobs/target/scala-3.7.1/sla-triage-flink-jobs-assembly-0.1.0.jar
AGENT_JAR := $(PROJECT_DIR)/agent-llm4s/target/scala-3.7.1/sla-triage-agent-assembly-0.1.0.jar

.PHONY: up down build build-flink build-agent pull-model submit-jobs demo simulate view clean

# --- Infrastructure ---

up:
	docker compose up -d

down:
	docker compose down

down-clean:
	docker compose down -v

# --- Build ---

build-flink:
	cd $(PROJECT_DIR)/flink-jobs && sbt assembly

build-agent:
	cd $(PROJECT_DIR)/agent-llm4s && sbt assembly

build: build-flink build-agent

# --- Deploy ---

pull-model:
	docker exec ollama ollama pull mistral

submit-jobs:
	docker cp $(FLINK_JAR) flink-jobmanager:/opt/flink/usrlib/sla-triage-flink-jobs.jar
	docker exec flink-jobmanager flink run -d -c st.btu.agentic.ai.playground.sla.contextbuilder.ContextBuilderJob /opt/flink/usrlib/sla-triage-flink-jobs.jar
	docker exec flink-jobmanager flink run -d -c st.btu.agentic.ai.playground.sla.policygate.PolicyGateJob /opt/flink/usrlib/sla-triage-flink-jobs.jar

# --- Run ---

simulate:
	docker compose --profile demo up simulator

view:
	docker compose --profile demo up viewer

# --- Full demo ---

demo: up pull-model build submit-jobs
	@echo ""
	@echo "Infrastructure, Flink jobs, and agent are running."
	@echo "  Flink dashboard:   http://localhost:8081"
	@echo "  Redpanda console:  http://localhost:8080"
	@echo ""
	@echo "To start the simulator:  make simulate"
	@echo "To start the viewer:     make view"

# --- Cleanup ---

clean:
	cd $(PROJECT_DIR)/flink-jobs && sbt clean
	cd $(PROJECT_DIR)/agent-llm4s && sbt clean
