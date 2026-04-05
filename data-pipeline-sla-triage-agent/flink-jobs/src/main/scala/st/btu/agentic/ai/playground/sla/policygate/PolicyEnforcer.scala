package st.btu.agentic.ai.playground.sla.policygate

import st.btu.agentic.ai.playground.sla.common.*
import st.btu.agentic.ai.playground.sla.common.given
import org.apache.flink.api.common.functions.OpenContext
import org.apache.flink.api.common.state.{ValueState, ValueStateDescriptor}
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction
import org.apache.flink.util.Collector
import org.apache.flinkx.api.OutputTag
import org.apache.flinkx.api.auto.*

import java.util.UUID
import scala.compiletime.uninitialized

/** Keyed by pipeline_id. Consumes agent decisions + pipeline context,
  * enforces policy rules, emits FinalAction and (optionally) OperatorAlert. */
class PolicyEnforcer
    extends KeyedCoProcessFunction[String, AgentDecisionRaw, PipelineContext, FinalAction]:

  private val CooldownDefault = 300

  private var lastActionMs: ValueState[java.lang.Long] = uninitialized
  private var lastAlertSignature: ValueState[String] = uninitialized
  private var latestEnvelope: ValueState[String] = uninitialized // JSON-serialized PolicyEnvelope
  private var latestSignals: ValueState[String] = uninitialized  // JSON-serialized List[SignalType]

  // Side output for operator alerts
  import PolicyEnforcer.AlertTag

  override def open(openContext: OpenContext): Unit =
    lastActionMs = getRuntimeContext.getState(new ValueStateDescriptor("lastActionMs", classOf[java.lang.Long]))
    lastAlertSignature = getRuntimeContext.getState(new ValueStateDescriptor("lastAlertSig", classOf[String]))
    latestEnvelope = getRuntimeContext.getState(new ValueStateDescriptor("latestEnvelope", classOf[String]))
    latestSignals = getRuntimeContext.getState(new ValueStateDescriptor("latestSignals", classOf[String]))

  // Input 1: agent decisions
  override def processElement1(
    decision: AgentDecisionRaw,
    ctx: KeyedCoProcessFunction[String, AgentDecisionRaw, PipelineContext, FinalAction]#Context,
    out: Collector[FinalAction],
  ): Unit =
    val nowMs = ctx.timerService().currentProcessingTime()
    val envelope = loadEnvelope()
    val signals = loadSignals()
    val gateNotes = scala.collection.mutable.ListBuffer.empty[GateNote]
    var actionType = decision.decision.action_type
    var priority = decision.decision.priority

    // 1. Cooldown check
    val lastAction = Option(lastActionMs.value()).map(_.longValue()).getOrElse(0L)
    val cooldownSec = envelope.map(_.cooldown_remaining_sec).getOrElse(CooldownDefault)
    if cooldownSec > 0 && (nowMs - lastAction) / 1000 < cooldownSec then
      actionType = ActionType.NO_ACTION
      gateNotes += GateNote.COOLDOWN_ACTIVE
    else
      gateNotes += GateNote.COOLDOWN_RESPECTED

    // 2. Allowed actions
    val allowed = envelope.map(_.allowed_actions).getOrElse(ActionType.values.toList)
    if actionType != ActionType.NO_ACTION && !allowed.contains(actionType) then
      actionType = ActionType.NO_ACTION
      gateNotes += GateNote.ACTION_NOT_ALLOWED
    else if actionType != ActionType.NO_ACTION then
      gateNotes += GateNote.ACTION_ALLOWED

    // 3. Priority cap
    val maxPriority = envelope.map(_.max_alert_priority).getOrElse(Priority.URGENT)
    if priorityOrdinal(priority) > priorityOrdinal(maxPriority) then
      priority = maxPriority
      gateNotes += GateNote.PRIORITY_CAPPED

    // 4. Dedupe
    val signature = s"${actionType}:${decision.reason_code}"
    if Option(lastAlertSignature.value()).contains(signature) && actionType != ActionType.NO_ACTION then
      actionType = ActionType.NO_ACTION
      gateNotes += GateNote.DUPLICATE_SUPPRESSED

    // 5. Auto-action safety
    val autoEnabled = envelope.exists(_.auto_actions_enabled)
    if !autoEnabled && isActuatorAction(actionType) then
      gateNotes += GateNote.AUTO_ACTIONS_DISABLED

    // 6. Escalation guard
    if actionType == ActionType.ESCALATE_INCIDENT then
      val hasSlaRisk = signals.contains(SignalType.SLA_BREACH_RISK)
      val hasCompound = signals.exists(s =>
        s == SignalType.STUCK_RETRY_LOOP || s == SignalType.ROW_COUNT_DROP
      )
      if !(hasSlaRisk && hasCompound) then
        actionType = ActionType.SEND_WARNING_ALERT
        gateNotes += GateNote.ESCALATION_GUARD_APPLIED

    // Update state
    if actionType != ActionType.NO_ACTION then
      lastActionMs.update(nowMs)
      lastAlertSignature.update(signature)

    val finalAction = FinalAction(
      action_id = s"a-${UUID.randomUUID().toString.take(8)}",
      ts = nowMs,
      pipeline_id = decision.pipeline_id,
      job_run_id = decision.job_run_id,
      action_type = actionType,
      priority = priority,
      gate_notes = gateNotes.toList,
    )
    out.collect(finalAction)

    // Emit operator alert via side output if action is not NO_ACTION
    if actionType != ActionType.NO_ACTION then
      val alert = OperatorAlert(
        ts = nowMs,
        pipeline_id = decision.pipeline_id,
        job_run_id = decision.job_run_id,
        summary = s"${actionType} for ${decision.pipeline_id} (${decision.reason_code})",
        recommended_action = decision.decision.follow_up_suggestion.toString,
        confidence = decision.confidence,
        explanation = decision.explanation,
      )
      ctx.output(AlertTag, alert)

  // Input 2: pipeline context (update envelope + signals state)
  override def processElement2(
    context: PipelineContext,
    ctx: KeyedCoProcessFunction[String, AgentDecisionRaw, PipelineContext, FinalAction]#Context,
    out: Collector[FinalAction],
  ): Unit =
    latestEnvelope.update(upickle.default.write(context.policy_envelope))
    latestSignals.update(upickle.default.write(context.detected_signals))

  // --- helpers ---

  private def loadEnvelope(): Option[PolicyEnvelope] =
    Option(latestEnvelope.value()).flatMap: json =>
      scala.util.Try(upickle.default.read[PolicyEnvelope](json)).toOption

  private def loadSignals(): List[SignalType] =
    Option(latestSignals.value()).flatMap: json =>
      scala.util.Try(upickle.default.read[List[SignalType]](json)).toOption
    .getOrElse(List.empty)

  private def priorityOrdinal(p: Priority): Int = p match
    case Priority.INFO    => 0
    case Priority.WARNING => 1
    case Priority.URGENT  => 2

  private def isActuatorAction(a: ActionType): Boolean = a match
    case ActionType.SUGGEST_RESTART_JOB | ActionType.SUGGEST_ROLLBACK_RECENT_DEPLOY => true
    case _ => false

object PolicyEnforcer:
  val AlertTag = OutputTag[OperatorAlert]("operator-alerts")
