"""Pydantic models matching the JSON Schema contracts."""

from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel


class EventType(str, Enum):
    JOB_STARTED = "JOB_STARTED"
    JOB_COMPLETED = "JOB_COMPLETED"
    JOB_FAILED = "JOB_FAILED"
    JOB_RETRY = "JOB_RETRY"
    LAG_UPDATE = "LAG_UPDATE"
    ROW_COUNT_REPORTED = "ROW_COUNT_REPORTED"
    SCHEMA_CHANGE_DETECTED = "SCHEMA_CHANGE_DETECTED"
    UPSTREAM_DELAY = "UPSTREAM_DELAY"
    DEPLOYMENT_EVENT = "DEPLOYMENT_EVENT"


class PipelinePriority(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class Schedule(str, Enum):
    HOURLY = "HOURLY"
    DAILY = "DAILY"
    STREAMING = "STREAMING"


class EventMetadata(BaseModel):
    env: str = "playground"
    owner_team: str = "data-platform"


class PipelineEvent(BaseModel):
    event_id: str
    ts: int
    pipeline_id: str
    job_run_id: str
    event_type: EventType
    value: Optional[float] = None
    unit: Optional[str] = None
    metadata: Optional[EventMetadata] = None


class PipelineConfig(BaseModel):
    pipeline_id: str
    sla_seconds: int
    expected_schedule: Schedule = Schedule.HOURLY
    max_retries_before_warning: int = 2
    alert_cooldown_sec: int = 300
    owner_team: str = "data-platform"
    priority: PipelinePriority = PipelinePriority.MEDIUM
