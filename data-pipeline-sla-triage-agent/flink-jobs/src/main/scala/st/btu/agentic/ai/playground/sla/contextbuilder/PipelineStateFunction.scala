package st.btu.agentic.ai.playground.sla.contextbuilder

import st.btu.agentic.ai.playground.sla.common.*
import org.apache.flink.api.common.functions.OpenContext
import org.apache.flink.api.common.state.{ListState, ListStateDescriptor, ValueState, ValueStateDescriptor}
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction
import org.apache.flink.util.Collector

import scala.compiletime.uninitialized
import scala.jdk.CollectionConverters.*

/** Keyed by pipeline_id. Maintains per-pipeline state from events + broadcast config.
  * Periodically emits PipelineContext via processing-time timers. */
class PipelineStateFunction
    extends KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]:

  // --- config broadcast state descriptor (shared with ContextBuilderJob) ---
  import PipelineStateFunction.ConfigDescriptor

  private val EvalIntervalMs = 15_000L
  private val LagHistorySize = 10
  private val DefaultBaselineRowCount = 2_450_000L

  // --- keyed value state ---
  private var runState: ValueState[String] = uninitialized
  private var runStartMs: ValueState[java.lang.Long] = uninitialized
  private var jobRunId: ValueState[String] = uninitialized
  private var retryCount: ValueState[java.lang.Integer] = uninitialized
  private var lastFailureMs: ValueState[java.lang.Long] = uninitialized
  private var latestLagSec: ValueState[java.lang.Integer] = uninitialized
  private var latestRowCount: ValueState[java.lang.Long] = uninitialized
  private var schemaChangeDetected: ValueState[java.lang.Boolean] = uninitialized
  private var deploymentMs: ValueState[java.lang.Long] = uninitialized
  private var upstreamDelayMs: ValueState[java.lang.Long] = uninitialized
  private var lastActionMs: ValueState[java.lang.Long] = uninitialized
  private var timerRegistered: ValueState[java.lang.Boolean] = uninitialized
  private var lagHistory: ListState[java.lang.Long] = uninitialized

  override def open(openContext: OpenContext): Unit =
    runState = getRuntimeContext.getState(new ValueStateDescriptor("runState", classOf[String]))
    runStartMs = getRuntimeContext.getState(new ValueStateDescriptor("runStartMs", classOf[java.lang.Long]))
    jobRunId = getRuntimeContext.getState(new ValueStateDescriptor("jobRunId", classOf[String]))
    retryCount = getRuntimeContext.getState(new ValueStateDescriptor("retryCount", classOf[java.lang.Integer]))
    lastFailureMs = getRuntimeContext.getState(new ValueStateDescriptor("lastFailureMs", classOf[java.lang.Long]))
    latestLagSec = getRuntimeContext.getState(new ValueStateDescriptor("latestLagSec", classOf[java.lang.Integer]))
    latestRowCount = getRuntimeContext.getState(new ValueStateDescriptor("latestRowCount", classOf[java.lang.Long]))
    schemaChangeDetected = getRuntimeContext.getState(new ValueStateDescriptor("schemaChange", classOf[java.lang.Boolean]))
    deploymentMs = getRuntimeContext.getState(new ValueStateDescriptor("deploymentMs", classOf[java.lang.Long]))
    upstreamDelayMs = getRuntimeContext.getState(new ValueStateDescriptor("upstreamDelayMs", classOf[java.lang.Long]))
    lastActionMs = getRuntimeContext.getState(new ValueStateDescriptor("lastActionMs", classOf[java.lang.Long]))
    timerRegistered = getRuntimeContext.getState(new ValueStateDescriptor("timerRegistered", classOf[java.lang.Boolean]))
    lagHistory = getRuntimeContext.getListState(new ListStateDescriptor("lagHistory", classOf[java.lang.Long]))

  // --- process pipeline events (keyed) ---
  override def processElement(
    event: PipelineEvent,
    ctx: KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]#ReadOnlyContext,
    out: Collector[PipelineContext],
  ): Unit =
    val nowMs = ctx.currentProcessingTime()

    event.event_type match
      case EventType.JOB_STARTED =>
        runState.update(RunState.RUNNING.toString)
        runStartMs.update(nowMs)
        jobRunId.update(event.job_run_id)
        retryCount.update(0)
        lastFailureMs.clear()
        latestLagSec.update(0)
        latestRowCount.clear()
        schemaChangeDetected.update(false)
        lagHistory.clear()
        registerEvalTimer(ctx, nowMs)

      case EventType.JOB_COMPLETED =>
        runState.update(RunState.COMPLETED.toString)

      case EventType.JOB_FAILED =>
        runState.update(RunState.FAILED.toString)
        lastFailureMs.update(nowMs)

      case EventType.JOB_RETRY =>
        val current = Option(retryCount.value()).map(_.intValue()).getOrElse(0)
        retryCount.update(current + 1)
        runState.update(RunState.RUNNING.toString)

      case EventType.LAG_UPDATE =>
        event.value.foreach: v =>
          val lagSec = v.toInt
          latestLagSec.update(lagSec)
          appendLagHistory(lagSec.toLong)

      case EventType.ROW_COUNT_REPORTED =>
        event.value.foreach: v =>
          latestRowCount.update(v.toLong)

      case EventType.SCHEMA_CHANGE_DETECTED =>
        schemaChangeDetected.update(true)

      case EventType.UPSTREAM_DELAY =>
        upstreamDelayMs.update(nowMs)

      case EventType.DEPLOYMENT_EVENT =>
        deploymentMs.update(nowMs)

  // --- process broadcast config ---
  override def processBroadcastElement(
    config: PipelineConfig,
    ctx: KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]#Context,
    out: Collector[PipelineContext],
  ): Unit =
    ctx.getBroadcastState(ConfigDescriptor).put(config.pipeline_id, config)

  // --- timer: build and emit context ---
  override def onTimer(
    timestamp: Long,
    ctx: KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]#OnTimerContext,
    out: Collector[PipelineContext],
  ): Unit =
    timerRegistered.update(false)
    val state = currentRunState
    if state == RunState.RUNNING || state == RunState.FAILED then
      val pipelineId = ctx.getCurrentKey
      val cfg = lookupConfigFromTimer(ctx, pipelineId)
      val nowMs = ctx.currentProcessingTime()
      val snap = buildSnapshot(nowMs, cfg)
      val signals = SignalDetector.detectAll(snap, cfg, nowMs)
      val envelope = buildPolicyEnvelope(cfg, signals, nowMs)

      out.collect(PipelineContext(
        ts = nowMs,
        pipeline_id = pipelineId,
        job_run_id = Option(jobRunId.value()).getOrElse("unknown"),
        current_run_state = state,
        run_duration_sec = snap.runDurationSec,
        sla_seconds = cfg.sla_seconds,
        sla_breach_risk = computeSlaBreachRisk(snap.runDurationSec, cfg.sla_seconds),
        retry_count = snap.retryCount,
        last_failure_sec_ago = snap.lastFailureMs.map(f => ((nowMs - f) / 1000).toInt),
        current_lag_sec = snap.latestLagSec,
        lag_trend_10m = snap.lagTrend,
        row_count_latest = snap.latestRowCount,
        row_count_baseline_avg = snap.rowCountBaselineAvg,
        row_count_deviation_pct = snap.rowCountDeviationPct,
        schema_change_detected = snap.schemaChangeDetected,
        recent_deployment_sec_ago = snap.deploymentTs.map(d => ((nowMs - d) / 1000).toInt),
        detected_signals = signals,
        policy_envelope = envelope,
      ))
      registerEvalTimerFromTimer(ctx, nowMs)

  // --- helpers ---

  private def currentRunState: RunState =
    Option(runState.value()).flatMap(s => RunState.values.find(_.toString == s)).getOrElse(RunState.IDLE)

  private def registerEvalTimer(
    ctx: KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]#ReadOnlyContext,
    nowMs: Long,
  ): Unit =
    if !Option(timerRegistered.value()).exists(_.booleanValue()) then
      ctx.timerService().registerProcessingTimeTimer(nowMs + EvalIntervalMs)
      timerRegistered.update(true)

  private def registerEvalTimerFromTimer(
    ctx: KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]#OnTimerContext,
    nowMs: Long,
  ): Unit =
    if !Option(timerRegistered.value()).exists(_.booleanValue()) then
      ctx.timerService().registerProcessingTimeTimer(nowMs + EvalIntervalMs)
      timerRegistered.update(true)

  private def appendLagHistory(lagSec: Long): Unit =
    val history = lagHistory.get().asScala.toList
    val trimmed = if history.size >= LagHistorySize then history.drop(1) else history
    lagHistory.clear()
    (trimmed :+ java.lang.Long.valueOf(lagSec)).foreach(lagHistory.add)

  private def computeLagTrend: LagTrend =
    val history = lagHistory.get().asScala.toList.map(_.longValue())
    if history.size < 3 then LagTrend.STABLE
    else
      val recent = history.takeRight(3)
      if recent(2) > recent(1) && recent(1) > recent(0) then LagTrend.UP
      else if recent(2) < recent(1) && recent(1) < recent(0) then LagTrend.DOWN
      else LagTrend.STABLE

  private def computeRowCountDeviation(baseline: Long): Option[Double] =
    Option(latestRowCount.value()).map: latest =>
      if baseline == 0 then 0.0 else (latest.doubleValue() - baseline) / baseline

  private def computeSlaBreachRisk(durationSec: Int, slaSec: Int): SlaBreachRisk =
    if slaSec <= 0 then SlaBreachRisk.NONE
    else
      val ratio = durationSec.toDouble / slaSec
      if ratio > 1.0 then SlaBreachRisk.HIGH
      else if ratio > 0.8 then SlaBreachRisk.HIGH
      else if ratio > 0.6 then SlaBreachRisk.MEDIUM
      else if ratio > 0.4 then SlaBreachRisk.LOW
      else SlaBreachRisk.NONE

  private def lookupConfig(
    ctx: KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]#ReadOnlyContext,
    pipelineId: String,
  ): PipelineConfig =
    val state = ctx.getBroadcastState(ConfigDescriptor)
    if state.contains(pipelineId) then state.get(pipelineId)
    else PipelineConfig(pipeline_id = pipelineId, sla_seconds = 3600)

  private def lookupConfigFromTimer(
    ctx: KeyedBroadcastProcessFunction[String, PipelineEvent, PipelineConfig, PipelineContext]#OnTimerContext,
    pipelineId: String,
  ): PipelineConfig =
    val state = ctx.getBroadcastState(ConfigDescriptor)
    if state.contains(pipelineId) then state.get(pipelineId)
    else PipelineConfig(pipeline_id = pipelineId, sla_seconds = 3600)

  private def buildSnapshot(nowMs: Long, cfg: PipelineConfig): PipelineSnapshot =
    val startMs = Option(runStartMs.value()).map(_.longValue()).getOrElse(nowMs)
    val baseline = Option.when(cfg.sla_seconds > 0)(DefaultBaselineRowCount)
    PipelineSnapshot(
      runState = currentRunState,
      runStartMs = startMs,
      runDurationSec = ((nowMs - startMs) / 1000).toInt,
      retryCount = Option(retryCount.value()).map(_.intValue()).getOrElse(0),
      lastFailureMs = Option(lastFailureMs.value()).map(_.longValue()),
      latestLagSec = Option(latestLagSec.value()).map(_.intValue()).getOrElse(0),
      lagTrend = computeLagTrend,
      latestRowCount = Option(latestRowCount.value()).map(_.longValue()),
      rowCountBaselineAvg = baseline,
      rowCountDeviationPct = baseline.flatMap(b => computeRowCountDeviation(b)),
      schemaChangeDetected = Option(schemaChangeDetected.value()).exists(_.booleanValue()),
      deploymentTs = Option(deploymentMs.value()).map(_.longValue()),
      upstreamDelayTs = Option(upstreamDelayMs.value()).map(_.longValue()),
    )

  private def buildPolicyEnvelope(cfg: PipelineConfig, signals: List[SignalType], nowMs: Long): PolicyEnvelope =
    val lastAction = Option(lastActionMs.value()).map(_.longValue()).getOrElse(0L)
    val cooldownRemaining = math.max(0, cfg.alert_cooldown_sec - ((nowMs - lastAction) / 1000).toInt)
    val maxPriority = if signals.exists(s => s == SignalType.SLA_BREACH_RISK || s == SignalType.POST_DEPLOY_REGRESSION_SUSPECTED)
      then Priority.URGENT
      else if signals.nonEmpty then Priority.WARNING
      else Priority.INFO

    PolicyEnvelope(
      allowed_actions = ActionType.values.toList,
      cooldown_remaining_sec = cooldownRemaining,
      max_alert_priority = maxPriority,
      auto_actions_enabled = false,
    )

object PipelineStateFunction:
  import org.apache.flink.api.common.state.MapStateDescriptor
  val ConfigDescriptor = new MapStateDescriptor[String, PipelineConfig](
    "pipeline-configs",
    classOf[String],
    classOf[PipelineConfig],
  )
