package st.btu.agentic.ai.playground.sla.agent

import upickle.default.read

import scala.util.{Failure, Success, Try}

/** LLM response JSON → AgentDecisionRaw, with fallback on any failure. */
object ResponseParser:

  /** Expected JSON shape from LLM (no ts/pipeline_id/job_run_id — those come from the input context). */
  final case class LlmResponse(
    decision: Decision,
    confidence: Double,
    reason_code: ReasonCode,
    explanation: String,
  ) derives upickle.default.ReadWriter

  def parse(raw: String, context: PipelineContext): AgentDecisionRaw =
    val nowMs = System.currentTimeMillis()
    Try(read[LlmResponse](raw.trim)) match
      case Success(resp) if isValid(resp) =>
        AgentDecisionRaw(
          ts = nowMs,
          pipeline_id = context.pipeline_id,
          job_run_id = context.job_run_id,
          decision = resp.decision,
          confidence = resp.confidence.max(0.0).min(1.0),
          reason_code = resp.reason_code,
          explanation = resp.explanation,
        )
      case Success(resp) =>
        fallback(context, nowMs, s"Validation failed: confidence=${resp.confidence}")
      case Failure(ex) =>
        fallback(context, nowMs, s"Parse error: ${ex.getMessage.take(120)}")

  private def isValid(resp: LlmResponse): Boolean =
    resp.confidence >= 0.0 && resp.confidence <= 1.0

  private def fallback(context: PipelineContext, nowMs: Long, diagnostic: String): AgentDecisionRaw =
    AgentDecisionRaw(
      ts = nowMs,
      pipeline_id = context.pipeline_id,
      job_run_id = context.job_run_id,
      decision = Decision(ActionType.NO_ACTION, Priority.INFO),
      confidence = 0.0,
      reason_code = ReasonCode.NORMAL,
      explanation = s"[FALLBACK] $diagnostic",
    )
