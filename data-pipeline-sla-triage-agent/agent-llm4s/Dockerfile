FROM eclipse-temurin:21-jre

WORKDIR /app
COPY target/scala-3.7.1/sla-triage-agent-assembly-0.1.0.jar /app/agent.jar

ENV LLM_MODEL=ollama/mistral
ENV OLLAMA_BASE_URL=http://ollama:11434
ENV KAFKA_BOOTSTRAP_SERVERS=redpanda:9092

CMD ["java", "-jar", "/app/agent.jar"]
