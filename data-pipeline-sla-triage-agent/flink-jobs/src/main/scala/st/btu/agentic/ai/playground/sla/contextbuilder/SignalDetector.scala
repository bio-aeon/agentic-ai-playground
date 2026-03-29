package st.btu.agentic.ai.playground.sla.contextbuilder

import st.btu.agentic.ai.playground.sla.common.*

/** Pure-function signal detection. Each method inspects snapshot state + config and returns
  * an optional signal if the condition is met. */
object SignalDetector:

  def detectAll(snap: PipelineSnapshot, cfg: PipelineConfig, nowMs: Long): List[SignalType] =
    List(
      slaBreachRisk(snap, cfg),
      stuckRetryLoop(snap, cfg),
      upstreamDelayImpact(snap, nowMs),
      rowCountDrop(snap),
      rowCountSpike(snap),
      schemaChangePresent(snap),
      postDeployRegression(snap, nowMs),
    ).flatten

  def slaBreachRisk(snap: PipelineSnapshot, cfg: PipelineConfig): Option[SignalType] =
    Option.when(
      snap.runState == RunState.RUNNING && snap.runDurationSec > cfg.sla_seconds * 0.8
    )(SignalType.SLA_BREACH_RISK)

  def stuckRetryLoop(snap: PipelineSnapshot, cfg: PipelineConfig): Option[SignalType] =
    Option.when(
      snap.retryCount >= cfg.max_retries_before_warning
    )(SignalType.STUCK_RETRY_LOOP)

  def upstreamDelayImpact(snap: PipelineSnapshot, nowMs: Long): Option[SignalType] =
    snap.upstreamDelayTs.flatMap: delayTs =>
      val secsAgo = (nowMs - delayTs) / 1000
      Option.when(secsAgo < 600 && snap.lagTrend == LagTrend.UP)(
        SignalType.UPSTREAM_DELAY_IMPACT_SUSPECTED
      )

  def rowCountDrop(snap: PipelineSnapshot): Option[SignalType] =
    snap.rowCountDeviationPct.flatMap: dev =>
      Option.when(dev < -0.30)(SignalType.ROW_COUNT_DROP)

  def rowCountSpike(snap: PipelineSnapshot): Option[SignalType] =
    snap.rowCountDeviationPct.flatMap: dev =>
      Option.when(dev > 1.0)(SignalType.ROW_COUNT_SPIKE)

  def schemaChangePresent(snap: PipelineSnapshot): Option[SignalType] =
    Option.when(snap.schemaChangeDetected)(SignalType.SCHEMA_CHANGE_PRESENT)

  def postDeployRegression(snap: PipelineSnapshot, nowMs: Long): Option[SignalType] =
    snap.deploymentTs.flatMap: deployTs =>
      val secsAgo = (nowMs - deployTs) / 1000
      val hasRegression = snap.runState == RunState.FAILED ||
        snap.lagTrend == LagTrend.UP ||
        snap.rowCountDeviationPct.exists(_ < -0.30)
      Option.when(secsAgo < 600 && hasRegression)(SignalType.POST_DEPLOY_REGRESSION_SUSPECTED)

/** Immutable snapshot of the per-pipeline state, used by signal detection. */
final case class PipelineSnapshot(
  runState: RunState,
  runStartMs: Long,
  runDurationSec: Int,
  retryCount: Int,
  lastFailureMs: Option[Long],
  latestLagSec: Int,
  lagTrend: LagTrend,
  latestRowCount: Option[Long],
  rowCountBaselineAvg: Option[Long],
  rowCountDeviationPct: Option[Double],
  schemaChangeDetected: Boolean,
  deploymentTs: Option[Long],
  upstreamDelayTs: Option[Long],
)
