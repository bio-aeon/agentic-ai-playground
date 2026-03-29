"""Scenario generators producing sequences of PipelineEvent."""

from __future__ import annotations

import random
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass

from simulator.models import EventMetadata, EventType, PipelineConfig, PipelineEvent

_META = EventMetadata()


def _eid() -> str:
    return f"e-{uuid.uuid4().hex[:8]}"


def _now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class ScenarioStep:
    """A single event plus how long to wait (in real seconds) before the next."""

    event: PipelineEvent
    delay_sec: float


def _step(
    pipeline_id: str,
    run_id: str,
    event_type: EventType,
    delay: float,
    value: float | None = None,
    unit: str | None = None,
) -> ScenarioStep:
    return ScenarioStep(
        event=PipelineEvent(
            event_id=_eid(),
            ts=_now_ms(),
            pipeline_id=pipeline_id,
            job_run_id=run_id,
            event_type=event_type,
            value=value,
            unit=unit,
            metadata=_META,
        ),
        delay_sec=delay,
    )


# --- Scenario A: Normal healthy run ---

def scenario_a(cfg: PipelineConfig) -> Iterator[ScenarioStep]:
    run_id = f"run-{uuid.uuid4().hex[:12]}"
    pid = cfg.pipeline_id
    sla = cfg.sla_seconds

    yield _step(pid, run_id, EventType.JOB_STARTED, delay=2.0)

    # Periodic stable lag updates
    for i in range(4):
        lag = random.randint(5, 30)
        yield _step(pid, run_id, EventType.LAG_UPDATE, delay=3.0, value=lag, unit="seconds")

    # Row count near baseline
    yield _step(pid, run_id, EventType.ROW_COUNT_REPORTED, delay=2.0, value=2_400_000, unit="rows")

    # Complete well within SLA
    yield _step(pid, run_id, EventType.JOB_COMPLETED, delay=1.0)


# --- Scenario B: SLA breach risk ---

def scenario_b(cfg: PipelineConfig) -> Iterator[ScenarioStep]:
    run_id = f"run-{uuid.uuid4().hex[:12]}"
    pid = cfg.pipeline_id

    yield _step(pid, run_id, EventType.JOB_STARTED, delay=2.0)

    # Lag climbs steadily
    for i in range(8):
        lag = 100 + i * 120
        yield _step(pid, run_id, EventType.LAG_UPDATE, delay=4.0, value=lag, unit="seconds")

    # Row count slightly below baseline
    yield _step(pid, run_id, EventType.ROW_COUNT_REPORTED, delay=2.0, value=1_900_000, unit="rows")

    # No JOB_COMPLETED — run keeps going past SLA


# --- Scenario C: Retry loop ---

def scenario_c(cfg: PipelineConfig) -> Iterator[ScenarioStep]:
    run_id = f"run-{uuid.uuid4().hex[:12]}"
    pid = cfg.pipeline_id

    yield _step(pid, run_id, EventType.JOB_STARTED, delay=2.0)

    for attempt in range(4):
        yield _step(pid, run_id, EventType.LAG_UPDATE, delay=3.0,
                     value=random.randint(200, 500), unit="seconds")
        yield _step(pid, run_id, EventType.JOB_FAILED, delay=2.0)
        yield _step(pid, run_id, EventType.JOB_RETRY, delay=2.0)


# --- Scenario D: Upstream delay ---

def scenario_d(cfg: PipelineConfig) -> Iterator[ScenarioStep]:
    run_id = f"run-{uuid.uuid4().hex[:12]}"
    pid = cfg.pipeline_id

    yield _step(pid, run_id, EventType.JOB_STARTED, delay=2.0)
    yield _step(pid, run_id, EventType.UPSTREAM_DELAY, delay=3.0, value=900, unit="seconds")

    # Lag rises after upstream delay
    for i in range(5):
        lag = 200 + i * 180
        yield _step(pid, run_id, EventType.LAG_UPDATE, delay=3.0, value=lag, unit="seconds")

    yield _step(pid, run_id, EventType.ROW_COUNT_REPORTED, delay=2.0, value=2_300_000, unit="rows")


# --- Scenario E: Post-deploy regression ---

def scenario_e(cfg: PipelineConfig) -> Iterator[ScenarioStep]:
    run_id = f"run-{uuid.uuid4().hex[:12]}"
    pid = cfg.pipeline_id

    yield _step(pid, run_id, EventType.DEPLOYMENT_EVENT, delay=2.0)
    yield _step(pid, run_id, EventType.JOB_STARTED, delay=2.0)
    yield _step(pid, run_id, EventType.SCHEMA_CHANGE_DETECTED, delay=3.0)

    # Row count crashes
    yield _step(pid, run_id, EventType.ROW_COUNT_REPORTED, delay=2.0, value=800_000, unit="rows")

    # Lag spikes
    for i in range(3):
        lag = 400 + i * 250
        yield _step(pid, run_id, EventType.LAG_UPDATE, delay=3.0, value=lag, unit="seconds")

    yield _step(pid, run_id, EventType.JOB_FAILED, delay=2.0)


# --- Scenario F: Noisy fluctuations ---

def scenario_f(cfg: PipelineConfig) -> Iterator[ScenarioStep]:
    run_id = f"run-{uuid.uuid4().hex[:12]}"
    pid = cfg.pipeline_id

    yield _step(pid, run_id, EventType.JOB_STARTED, delay=2.0)

    for i in range(6):
        lag = random.randint(10, 80)
        yield _step(pid, run_id, EventType.LAG_UPDATE, delay=3.0, value=lag, unit="seconds")

    # Row count wiggles mildly around baseline
    row_count = 2_450_000 + random.randint(-100_000, 100_000)
    yield _step(pid, run_id, EventType.ROW_COUNT_REPORTED, delay=2.0, value=row_count, unit="rows")

    yield _step(pid, run_id, EventType.JOB_COMPLETED, delay=1.0)


# --- Registry ---

SCENARIOS: dict[str, type[Iterator[ScenarioStep]]] = {
    "A": scenario_a,
    "B": scenario_b,
    "C": scenario_c,
    "D": scenario_d,
    "E": scenario_e,
    "F": scenario_f,
}
