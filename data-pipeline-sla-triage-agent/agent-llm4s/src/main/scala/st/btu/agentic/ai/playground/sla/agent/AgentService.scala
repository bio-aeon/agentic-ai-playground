package st.btu.agentic.ai.playground.sla.agent

import com.typesafe.config.ConfigFactory
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.llm4s.config.Llm4sConfig
import org.llm4s.llmconnect.{LLMClient, LLMConnect}
import org.llm4s.llmconnect.model.{Conversation, SystemMessage, UserMessage}
import upickle.default.{read, write}

import java.time.Duration
import java.util.{Collections, Properties}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

object AgentService:
  private val logger = org.slf4j.LoggerFactory.getLogger("AgentService")

  def main(args: Array[String]): Unit =
    val appConfig = ConfigFactory.load()
    val brokers = appConfig.getString("kafka.bootstrap-servers")
    val inputTopic = appConfig.getString("kafka.input-topic")
    val outputTopic = appConfig.getString("kafka.output-topic")
    val groupId = appConfig.getString("kafka.consumer.group-id")

    val consumer = createConsumer(brokers, groupId)
    val producer = createProducer(brokers)
    consumer.subscribe(Collections.singletonList(inputTopic))

    // Init LLM4S client via Llm4sConfig (reads LLM_MODEL env var)
    val llmClient: LLMClient = (for
      providerConfig <- Llm4sConfig.provider()
      client <- LLMConnect.getClient(providerConfig)
    yield client) match
      case Right(client) =>
        logger.info("LLM4S client initialized successfully")
        client
      case Left(err) =>
        logger.error("Failed to init LLM4S client: {}", err.formatted)
        sys.exit(1)

    logger.info("AgentService started — consuming from {}", inputTopic)

    while true do
      val records = consumer.poll(Duration.ofMillis(500))
      for record <- records.asScala do
        Try(read[PipelineContext](record.value())) match
          case Failure(ex) =>
            logger.warn("Failed to parse PipelineContext: {}", ex.getMessage)
          case Success(context) =>
            val startNs = System.nanoTime()
            val decision = processContext(context, llmClient)
            val latencyMs = (System.nanoTime() - startNs) / 1_000_000
            logger.info(
              "[{}] action={} confidence={} latency={}ms",
              context.pipeline_id,
              decision.decision.action_type,
              f"${decision.confidence}%.2f",
              latencyMs.toString,
            )
            val json = write(decision)
            producer.send(new ProducerRecord(outputTopic, context.pipeline_id, json))
      producer.flush()

  private def processContext(context: PipelineContext, llmClient: LLMClient): AgentDecisionRaw =
    val (systemPrompt, userPrompt) = TriagePrompt.buildMessages(context)
    val conversation = Conversation(Seq(
      SystemMessage(systemPrompt),
      UserMessage(userPrompt),
    ))

    llmClient.complete(conversation) match
      case Right(completion) =>
        ResponseParser.parse(completion.content, context)
      case Left(err) =>
        logger.warn("LLM call failed: {}", err.formatted)
        ResponseParser.parse("", context) // triggers fallback

  private def createConsumer(brokers: String, groupId: String): KafkaConsumer[String, String] =
    val props = new Properties()
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
    new KafkaConsumer[String, String](props)

  private def createProducer(brokers: String): KafkaProducer[String, String] =
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "1")
    new KafkaProducer[String, String](props)
