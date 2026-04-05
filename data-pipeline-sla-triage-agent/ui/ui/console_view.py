"""Console viewer — multi-topic Kafka consumer with rich terminal output."""

from __future__ import annotations

import json
import signal
import sys
import threading
import time
from collections import defaultdict
from typing import Any

import click
from confluent_kafka import Consumer, KafkaError
from rich.console import Console
from rich.live import Live
from rich.table import Table
from rich.text import Text

TOPICS = [
    "pipeline_events",
    "pipeline_context",
    "agent_decisions_raw",
    "final_actions",
    "operator_alerts",
]

console = Console()


class PipelineState:
    def __init__(self) -> None:
        self.pipeline_id: str = ""
        self.job_run_id: str = ""
        self.run_state: str = ""
        self.duration_sec: int = 0
        self.sla_seconds: int = 0
        self.sla_breach_risk: str = ""
        self.signals: list[str] = []
        self.agent_action: str = ""
        self.agent_confidence: float = 0.0
        self.agent_reason: str = ""
        self.agent_explanation: str = ""
        self.final_action: str = ""
        self.final_priority: str = ""
        self.gate_notes: list[str] = []
        self.alert_summary: str = ""
        self.last_event: str = ""
        self.last_update: float = 0.0


class DashboardState:
    def __init__(self) -> None:
        self.pipelines: dict[str, PipelineState] = defaultdict(PipelineState)
        self.event_log: list[str] = []
        self.lock = threading.Lock()

    def update_from_event(self, topic: str, value: dict[str, Any]) -> None:
        with self.lock:
            pid = value.get("pipeline_id", "unknown")
            state = self.pipelines[pid]
            state.pipeline_id = pid
            state.last_update = time.time()

            if topic == "pipeline_events":
                state.last_event = value.get("event_type", "")
                self._log(f"[dim]{pid}[/] {state.last_event}")

            elif topic == "pipeline_context":
                state.job_run_id = value.get("job_run_id", "")
                state.run_state = value.get("current_run_state", "")
                state.duration_sec = value.get("run_duration_sec", 0)
                state.sla_seconds = value.get("sla_seconds", 0)
                state.sla_breach_risk = value.get("sla_breach_risk", "")
                state.signals = value.get("detected_signals", [])
                self._log(f"[cyan]{pid}[/] context: {state.run_state} signals={state.signals}")

            elif topic == "agent_decisions_raw":
                decision = value.get("decision", {})
                state.agent_action = decision.get("action_type", "")
                state.agent_confidence = value.get("confidence", 0.0)
                state.agent_reason = value.get("reason_code", "")
                state.agent_explanation = value.get("explanation", "")
                self._log(f"[yellow]{pid}[/] agent: {state.agent_action} ({state.agent_confidence:.0%})")

            elif topic == "final_actions":
                state.final_action = value.get("action_type", "")
                state.final_priority = value.get("priority", "")
                state.gate_notes = value.get("gate_notes", [])
                self._log(f"[green]{pid}[/] final: {state.final_action} [{state.final_priority}]")

            elif topic == "operator_alerts":
                state.alert_summary = value.get("summary", "")
                self._log(f"[bold red]{pid}[/] ALERT: {state.alert_summary}")

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self.event_log.append(f"{ts} {msg}")
        if len(self.event_log) > 50:
            self.event_log = self.event_log[-50:]


def build_table(state: DashboardState) -> Table:
    table = Table(title="SLA Triage Agent — Live Dashboard", expand=True)
    table.add_column("Pipeline", style="bold", width=25)
    table.add_column("State", width=10)
    table.add_column("Duration/SLA", width=14)
    table.add_column("Signals", width=30)
    table.add_column("Agent Decision", width=25)
    table.add_column("Final Action", width=25)
    table.add_column("Alert", width=30)

    with state.lock:
        for pid in sorted(state.pipelines.keys()):
            p = state.pipelines[pid]
            if time.time() - p.last_update > 300:
                continue

            # State color
            state_style = "green"
            if p.run_state == "FAILED":
                state_style = "red"
            elif p.sla_breach_risk in ("HIGH", "MEDIUM"):
                state_style = "yellow"

            # Duration / SLA
            sla_remaining = max(0, p.sla_seconds - p.duration_sec) if p.sla_seconds > 0 else 0
            duration_str = f"{p.duration_sec}s / {p.sla_seconds}s"

            # Signals
            signals_str = ", ".join(p.signals) if p.signals else "-"

            # Agent
            agent_str = f"{p.agent_action}\n{p.agent_confidence:.0%} {p.agent_reason}" if p.agent_action else "-"

            # Final
            final_str = f"{p.final_action} [{p.final_priority}]" if p.final_action else "-"
            if p.gate_notes:
                final_str += f"\n{', '.join(p.gate_notes)}"

            # Alert
            alert_str = p.alert_summary[:60] if p.alert_summary else "-"

            table.add_row(
                pid,
                Text(p.run_state, style=state_style),
                duration_str,
                signals_str,
                agent_str,
                final_str,
                alert_str,
            )

    return table


def build_display(state: DashboardState) -> Table:
    from rich.panel import Panel
    from rich.layout import Layout
    from rich.text import Text as RichText

    main_table = build_table(state)

    # Event log
    with state.lock:
        log_lines = state.event_log[-15:]

    log_text = RichText()
    for line in log_lines:
        log_text.append(line + "\n")

    log_panel = Panel(log_text, title="Event Log", border_style="dim", height=18)

    # Combine into a layout
    layout = Table.grid(expand=True)
    layout.add_row(main_table)
    layout.add_row(log_panel)
    return layout


def consume_loop(
    state: DashboardState,
    bootstrap_servers: str,
    from_beginning: bool,
) -> None:
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": "sla-triage-console-viewer",
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.auto.commit": "true",
    }
    consumer = Consumer(conf)
    consumer.subscribe(TOPICS)

    try:
        while True:
            msg = consumer.poll(timeout=0.5)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    console.print(f"[red]Kafka error: {msg.error()}[/]")
                continue
            try:
                value = json.loads(msg.value().decode("utf-8"))
                state.update_from_event(msg.topic(), value)
            except (json.JSONDecodeError, UnicodeDecodeError):
                pass
    finally:
        consumer.close()


@click.command()
@click.option("--bootstrap-servers", default="localhost:19092", help="Kafka bootstrap servers")
@click.option("--from-beginning", is_flag=True, help="Consume from earliest offset")
def main(bootstrap_servers: str, from_beginning: bool) -> None:
    state = DashboardState()

    # Run Kafka consumer in background thread
    consumer_thread = threading.Thread(
        target=consume_loop,
        args=(state, bootstrap_servers, from_beginning),
        daemon=True,
    )
    consumer_thread.start()

    # Live display
    try:
        with Live(build_display(state), console=console, refresh_per_second=2) as live:
            while True:
                live.update(build_display(state))
                time.sleep(0.5)
    except KeyboardInterrupt:
        console.print("[dim]Shutting down...[/]")


if __name__ == "__main__":
    main()
