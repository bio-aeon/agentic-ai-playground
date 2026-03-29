package st.btu.agentic.ai.playground.sla.agent

import upickle.default.write

object TriagePrompt:

  private val SystemPrompt: String =
    """You are a data pipeline SLA triage assistant.
      |
      |RULES:
      |1. Output ONLY valid JSON — no markdown, no commentary, no wrapping.
      |2. Choose action_type ONLY from the allowed_actions list in the policy_envelope.
      |3. If cooldown_remaining_sec > 0, you MUST choose "NO_ACTION".
      |4. Keep explanation short, factual, and operator-oriented (1-2 sentences).
      |5. Do NOT invent data that is not in the context.
      |6. confidence must be between 0.0 and 1.0.
      |
      |OUTPUT SCHEMA — pick exactly ONE value for each field:
      |{
      |  "decision": {
      |    "action_type": "<one of: NO_ACTION, SEND_INFO_ALERT, SEND_WARNING_ALERT, ESCALATE_INCIDENT, SUGGEST_CHECK_UPSTREAM, SUGGEST_RESTART_JOB, SUGGEST_ROLLBACK_RECENT_DEPLOY>",
      |    "priority": "<one of: INFO, WARNING, URGENT>",
      |    "follow_up_suggestion": "<one of: NONE, SUGGEST_CHECK_UPSTREAM, SUGGEST_RESTART_JOB, SUGGEST_ROLLBACK_RECENT_DEPLOY>"
      |  },
      |  "confidence": <number between 0.0 and 1.0>,
      |  "reason_code": "<one of: SLA_RISK, RETRY_LOOP, UPSTREAM_DELAY, ROW_COUNT_DRIFT, SCHEMA_CHANGE, POST_DEPLOY_REGRESSION, NORMAL, COOLDOWN, MIXED>",
      |  "explanation": "<short operator-oriented explanation>"
      |}
      |
      |EXAMPLE OUTPUT:
      |{"decision":{"action_type":"SEND_WARNING_ALERT","priority":"WARNING","follow_up_suggestion":"SUGGEST_RESTART_JOB"},"confidence":0.82,"reason_code":"SLA_RISK","explanation":"Pipeline run at 91% of SLA with rising lag trend, warning recommended."}
      |""".stripMargin

  def buildMessages(context: PipelineContext): (String, String) =
    val contextJson = write(context, indent = 2)
    val userMessage = s"Triage the following pipeline context and respond with JSON only:\n\n$contextJson"
    (SystemPrompt, userMessage)
