package st.btu.agentic.ai.playground.sla.contextbuilder

import st.btu.agentic.ai.playground.sla.common.*
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.connector.kafka.sink.{KafkaRecordSerializationSchema, KafkaSink}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flinkx.api.*
import org.apache.flinkx.api.auto.*

object ContextBuilderJob:
  def main(args: Array[String]): Unit =
    val brokers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")

    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.enableCheckpointing(30_000L)

    // --- event source ---
    val eventSource = KafkaSource.builder[PipelineEvent]()
      .setBootstrapServers(brokers)
      .setTopics("pipeline_events")
      .setGroupId("context-builder")
      .setStartingOffsets(OffsetsInitializer.latest())
      .setValueOnlyDeserializer(JsonDeserializationSchema[PipelineEvent]())
      .build()

    val events = env
      .fromSource(eventSource, WatermarkStrategy.noWatermarks(), "pipeline-events")
      .keyBy(_.pipeline_id)

    // --- config broadcast source ---
    val configSource = KafkaSource.builder[PipelineConfig]()
      .setBootstrapServers(brokers)
      .setTopics("pipeline_configs")
      .setGroupId("context-builder-configs")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(JsonDeserializationSchema[PipelineConfig]())
      .build()

    val configStream = env
      .fromSource(configSource, WatermarkStrategy.noWatermarks(), "pipeline-configs")
      .broadcast(PipelineStateFunction.ConfigDescriptor)

    // --- connect and process ---
    val contextStream = events
      .connect(configStream)
      .process(PipelineStateFunction())

    // --- sink ---
    val kafkaSink = KafkaSink.builder[PipelineContext]()
      .setBootstrapServers(brokers)
      .setRecordSerializer(
        KafkaRecordSerializationSchema.builder[PipelineContext]()
          .setTopic("pipeline_context")
          .setValueSerializationSchema(JsonSerializationSchema[PipelineContext]())
          .build()
      )
      .build()

    contextStream.sinkTo(kafkaSink)

    env.execute("SLA Triage — Context Builder")
