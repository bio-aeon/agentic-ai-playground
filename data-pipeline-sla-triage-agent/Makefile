PROJECT_DIR := $(shell dirname $(realpath $(lastword $(MAKEFILE_LIST))))
FLINK_JAR := $(PROJECT_DIR)/flink-jobs/target/scala-3.7.1/sla-triage-flink-jobs-assembly-0.1.0.jar
AGENT_JAR := $(PROJECT_DIR)/agent-llm4s/target/scala-3.7.1/sla-triage-agent-assembly-0.1.0.jar

.PHONY: up down create-topics pull-model build-flink build-agent submit-jobs simulate view clean

up:
	docker compose up -d

down:
	docker compose down

create-topics:
	docker exec redpanda rpk topic create pipeline_events --partitions 4
	docker exec redpanda rpk topic create pipeline_configs --partitions 1 -c cleanup.policy=compact
	docker exec redpanda rpk topic create pipeline_context --partitions 4
	docker exec redpanda rpk topic create agent_decisions_raw --partitions 4
	docker exec redpanda rpk topic create final_actions --partitions 4
	docker exec redpanda rpk topic create operator_alerts --partitions 4

pull-model:
	docker exec ollama ollama pull mistral

build-flink:
	cd $(PROJECT_DIR)/flink-jobs && sbt assembly

build-agent:
	cd $(PROJECT_DIR)/agent-llm4s && sbt assembly

submit-context-builder:
	docker cp $(FLINK_JAR) flink-jobmanager:/opt/flink/usrlib/sla-triage-flink-jobs.jar
	docker exec flink-jobmanager flink run -d -c st.btu.agentic.ai.playground.sla.contextbuilder.ContextBuilderJob /opt/flink/usrlib/sla-triage-flink-jobs.jar

submit-policy-gate:
	docker cp $(FLINK_JAR) flink-jobmanager:/opt/flink/usrlib/sla-triage-flink-jobs.jar
	docker exec flink-jobmanager flink run -d -c st.btu.agentic.ai.playground.sla.policygate.PolicyGateJob /opt/flink/usrlib/sla-triage-flink-jobs.jar

submit-jobs: submit-context-builder submit-policy-gate

simulate:
	cd $(PROJECT_DIR)/simulator && python3 -m simulator --scenario mix

view:
	cd $(PROJECT_DIR)/ui && python3 -m ui

build: build-flink build-agent

demo: up create-topics pull-model build submit-jobs simulate

clean:
	cd $(PROJECT_DIR)/flink-jobs && sbt clean
	cd $(PROJECT_DIR)/agent-llm4s && sbt clean
