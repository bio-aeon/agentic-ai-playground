package st.btu.agentic.ai.playground.sla.common

import upickle.default.*

// ---------- enums (serialized as plain JSON strings) ----------

enum EventType:
  case JOB_STARTED, JOB_COMPLETED, JOB_FAILED, JOB_RETRY,
       LAG_UPDATE, ROW_COUNT_REPORTED, SCHEMA_CHANGE_DETECTED,
       UPSTREAM_DELAY, DEPLOYMENT_EVENT
given ReadWriter[EventType] = readwriter[String].bimap(_.toString, EventType.valueOf)

enum ActionType:
  case NO_ACTION, SEND_INFO_ALERT, SEND_WARNING_ALERT, ESCALATE_INCIDENT,
       SUGGEST_CHECK_UPSTREAM, SUGGEST_RESTART_JOB, SUGGEST_ROLLBACK_RECENT_DEPLOY
given ReadWriter[ActionType] = readwriter[String].bimap(_.toString, ActionType.valueOf)

enum Priority:
  case INFO, WARNING, URGENT
given ReadWriter[Priority] = readwriter[String].bimap(_.toString, Priority.valueOf)

enum PipelinePriority:
  case LOW, MEDIUM, HIGH
given ReadWriter[PipelinePriority] = readwriter[String].bimap(_.toString, PipelinePriority.valueOf)

enum SignalType:
  case SLA_BREACH_RISK, STUCK_RETRY_LOOP, UPSTREAM_DELAY_IMPACT_SUSPECTED,
       ROW_COUNT_DROP, ROW_COUNT_SPIKE, SCHEMA_CHANGE_PRESENT,
       POST_DEPLOY_REGRESSION_SUSPECTED
given ReadWriter[SignalType] = readwriter[String].bimap(_.toString, SignalType.valueOf)

enum ReasonCode:
  case SLA_RISK, RETRY_LOOP, UPSTREAM_DELAY, ROW_COUNT_DRIFT,
       SCHEMA_CHANGE, POST_DEPLOY_REGRESSION, NORMAL, COOLDOWN, MIXED
given ReadWriter[ReasonCode] = readwriter[String].bimap(_.toString, ReasonCode.valueOf)

enum LagTrend:
  case STABLE, UP, DOWN
given ReadWriter[LagTrend] = readwriter[String].bimap(_.toString, LagTrend.valueOf)

enum RunState:
  case IDLE, RUNNING, FAILED, COMPLETED
given ReadWriter[RunState] = readwriter[String].bimap(_.toString, RunState.valueOf)

enum SlaBreachRisk:
  case NONE, LOW, MEDIUM, HIGH
given ReadWriter[SlaBreachRisk] = readwriter[String].bimap(_.toString, SlaBreachRisk.valueOf)

enum FollowUpSuggestion:
  case NONE, SUGGEST_CHECK_UPSTREAM, SUGGEST_RESTART_JOB, SUGGEST_ROLLBACK_RECENT_DEPLOY
given ReadWriter[FollowUpSuggestion] = readwriter[String].bimap(_.toString, FollowUpSuggestion.valueOf)

enum GateNote:
  case COOLDOWN_ACTIVE, COOLDOWN_RESPECTED, ACTION_ALLOWED, ACTION_NOT_ALLOWED,
       PRIORITY_CAPPED, DUPLICATE_SUPPRESSED, AUTO_ACTIONS_DISABLED,
       ESCALATION_GUARD_APPLIED
given ReadWriter[GateNote] = readwriter[String].bimap(_.toString, GateNote.valueOf)

enum Schedule:
  case HOURLY, DAILY, STREAMING
given ReadWriter[Schedule] = readwriter[String].bimap(_.toString, Schedule.valueOf)

// ---------- event metadata ----------

final case class EventMetadata(
  env: String = "playground",
  owner_team: String = "data-platform"
) derives ReadWriter

// ---------- topic payloads ----------

final case class PipelineEvent(
  event_id: String,
  ts: Long,
  pipeline_id: String,
  job_run_id: String,
  event_type: EventType,
  value: Option[Double] = None,
  unit: Option[String] = None,
  metadata: Option[EventMetadata] = None
) derives ReadWriter

final case class PipelineConfig(
  pipeline_id: String,
  sla_seconds: Int,
  expected_schedule: Schedule = Schedule.HOURLY,
  max_retries_before_warning: Int = 2,
  alert_cooldown_sec: Int = 300,
  owner_team: String = "data-platform",
  priority: PipelinePriority = PipelinePriority.MEDIUM
) derives ReadWriter

final case class PolicyEnvelope(
  allowed_actions: List[ActionType],
  cooldown_remaining_sec: Int,
  max_alert_priority: Priority,
  auto_actions_enabled: Boolean
) derives ReadWriter

final case class PipelineContext(
  ts: Long,
  pipeline_id: String,
  job_run_id: String,
  current_run_state: RunState,
  run_duration_sec: Int = 0,
  sla_seconds: Int = 0,
  sla_breach_risk: SlaBreachRisk = SlaBreachRisk.NONE,
  retry_count: Int = 0,
  last_failure_sec_ago: Option[Int] = None,
  current_lag_sec: Int = 0,
  lag_trend_10m: LagTrend = LagTrend.STABLE,
  row_count_latest: Option[Long] = None,
  row_count_baseline_avg: Option[Long] = None,
  row_count_deviation_pct: Option[Double] = None,
  schema_change_detected: Boolean = false,
  recent_deployment_sec_ago: Option[Int] = None,
  detected_signals: List[SignalType] = List.empty,
  policy_envelope: PolicyEnvelope
) derives ReadWriter

final case class Decision(
  action_type: ActionType,
  priority: Priority,
  follow_up_suggestion: FollowUpSuggestion = FollowUpSuggestion.NONE
) derives ReadWriter

final case class AgentDecisionRaw(
  ts: Long,
  pipeline_id: String,
  job_run_id: String,
  decision: Decision,
  confidence: Double,
  reason_code: ReasonCode,
  explanation: String
) derives ReadWriter

final case class FinalAction(
  action_id: String,
  ts: Long,
  pipeline_id: String,
  job_run_id: String,
  action_type: ActionType,
  priority: Priority,
  source: String = "LLM4S_WITH_POLICY_GATE",
  gate_notes: List[GateNote] = List.empty
) derives ReadWriter

final case class OperatorAlert(
  ts: Long,
  pipeline_id: String,
  job_run_id: String,
  summary: String,
  recommended_action: String,
  confidence: Double,
  explanation: String
) derives ReadWriter
