package st.btu.agentic.ai.playground.sla.policygate

import st.btu.agentic.ai.playground.sla.common.*
import st.btu.agentic.ai.playground.sla.common.given
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.connector.kafka.sink.{KafkaRecordSerializationSchema, KafkaSink}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flinkx.api.*
import org.apache.flinkx.api.auto.*

object PolicyGateJob:
  def main(args: Array[String]): Unit =
    val brokers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")

    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.enableCheckpointing(30_000L)

    // --- agent decisions source ---
    val decisionsSource = KafkaSource.builder[AgentDecisionRaw]()
      .setBootstrapServers(brokers)
      .setTopics("agent_decisions_raw")
      .setGroupId("policy-gate")
      .setStartingOffsets(OffsetsInitializer.latest())
      .setValueOnlyDeserializer(JsonDeserializationSchema[AgentDecisionRaw]())
      .build()

    val decisions = env
      .fromSource(decisionsSource, WatermarkStrategy.noWatermarks(), "agent-decisions")
      .keyBy(_.pipeline_id)

    // --- pipeline context source (for policy envelope updates) ---
    val contextSource = KafkaSource.builder[PipelineContext]()
      .setBootstrapServers(brokers)
      .setTopics("pipeline_context")
      .setGroupId("policy-gate-context")
      .setStartingOffsets(OffsetsInitializer.latest())
      .setValueOnlyDeserializer(JsonDeserializationSchema[PipelineContext]())
      .build()

    val contexts = env
      .fromSource(contextSource, WatermarkStrategy.noWatermarks(), "pipeline-context")
      .keyBy(_.pipeline_id)

    // --- connect and process ---
    val enforcer = PolicyEnforcer()
    val resultStream = decisions
      .connect(contexts)
      .process(enforcer)

    // --- final actions sink ---
    val actionsSink = KafkaSink.builder[FinalAction]()
      .setBootstrapServers(brokers)
      .setRecordSerializer(
        KafkaRecordSerializationSchema.builder[FinalAction]()
          .setTopic("final_actions")
          .setValueSerializationSchema(JsonSerializationSchema[FinalAction]())
          .build()
      )
      .build()

    resultStream.sinkTo(actionsSink)

    // --- operator alerts sink (side output) ---
    val alertsSink = KafkaSink.builder[OperatorAlert]()
      .setBootstrapServers(brokers)
      .setRecordSerializer(
        KafkaRecordSerializationSchema.builder[OperatorAlert]()
          .setTopic("operator_alerts")
          .setValueSerializationSchema(JsonSerializationSchema[OperatorAlert]())
          .build()
      )
      .build()

    resultStream.getSideOutput(PolicyEnforcer.AlertTag).sinkTo(alertsSink)

    env.execute("SLA Triage — Policy Gate")
