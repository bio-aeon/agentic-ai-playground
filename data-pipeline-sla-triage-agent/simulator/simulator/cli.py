"""CLI entry point for the simulator."""

from __future__ import annotations

import logging
import random
import time

import click

from simulator.models import PipelineConfig, PipelinePriority, Schedule
from simulator.producer import EventProducer
from simulator.scenarios import SCENARIOS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

PIPELINE_CONFIGS = [
    PipelineConfig(
        pipeline_id="billing_hourly_ingest",
        sla_seconds=1800,
        expected_schedule=Schedule.HOURLY,
        max_retries_before_warning=2,
        alert_cooldown_sec=300,
        owner_team="data-platform",
        priority=PipelinePriority.HIGH,
    ),
    PipelineConfig(
        pipeline_id="user_events_streaming",
        sla_seconds=600,
        expected_schedule=Schedule.STREAMING,
        max_retries_before_warning=3,
        alert_cooldown_sec=120,
        owner_team="data-platform",
        priority=PipelinePriority.MEDIUM,
    ),
    PipelineConfig(
        pipeline_id="analytics_daily_rollup",
        sla_seconds=7200,
        expected_schedule=Schedule.DAILY,
        max_retries_before_warning=1,
        alert_cooldown_sec=600,
        owner_team="analytics",
        priority=PipelinePriority.LOW,
    ),
    PipelineConfig(
        pipeline_id="ad_clicks_realtime",
        sla_seconds=300,
        expected_schedule=Schedule.STREAMING,
        max_retries_before_warning=2,
        alert_cooldown_sec=60,
        owner_team="ads-eng",
        priority=PipelinePriority.HIGH,
    ),
]


@click.command()
@click.option(
    "--scenario",
    type=click.Choice(list(SCENARIOS.keys()) + ["mix"], case_sensitive=False),
    default="mix",
    help="Scenario to run (A-F or mix for random)",
)
@click.option("--speed-factor", type=float, default=1.0, help="Time compression factor (higher = faster)")
@click.option("--bootstrap-servers", type=str, default="localhost:19092", help="Kafka bootstrap servers")
@click.option("--loops", type=int, default=1, help="Number of scenario loops (0 = infinite)")
def main(scenario: str, speed_factor: float, bootstrap_servers: str, loops: int) -> None:
    producer = EventProducer(bootstrap_servers)

    # Publish pipeline configs on startup
    for cfg in PIPELINE_CONFIGS:
        producer.send_config(cfg)
        logger.info("Published config for %s", cfg.pipeline_id)
    producer.flush()

    iteration = 0
    while loops == 0 or iteration < loops:
        iteration += 1
        logger.info("=== Loop %d ===", iteration)

        for cfg in PIPELINE_CONFIGS:
            scenario_key = scenario.upper() if scenario.upper() != "MIX" else random.choice(list(SCENARIOS.keys()))
            scenario_fn = SCENARIOS[scenario_key]
            logger.info("Pipeline %s → scenario %s", cfg.pipeline_id, scenario_key)

            for step in scenario_fn(cfg):
                producer.send_event(step.event)
                logger.info(
                    "  [%s] %s (value=%s)",
                    step.event.pipeline_id,
                    step.event.event_type.value,
                    step.event.value,
                )
                adjusted_delay = step.delay_sec / max(speed_factor, 0.1)
                time.sleep(adjusted_delay)

            producer.flush()

        logger.info("=== Loop %d complete ===", iteration)
        if loops == 0 or iteration < loops:
            time.sleep(5.0 / max(speed_factor, 0.1))

    producer.flush()
    logger.info("Simulator finished.")


if __name__ == "__main__":
    main()
