"""Kafka producer for pipeline events and configs."""

from __future__ import annotations

import json
import logging

from confluent_kafka import Producer

from simulator.models import PipelineConfig, PipelineEvent

logger = logging.getLogger(__name__)


class EventProducer:
    def __init__(self, bootstrap_servers: str = "localhost:19092") -> None:
        self._producer = Producer({"bootstrap.servers": bootstrap_servers})

    def send_event(self, event: PipelineEvent) -> None:
        self._producer.produce(
            topic="pipeline_events",
            key=event.pipeline_id.encode(),
            value=event.model_dump_json().encode(),
            callback=self._delivery_cb,
        )
        self._producer.poll(0)

    def send_config(self, config: PipelineConfig) -> None:
        self._producer.produce(
            topic="pipeline_configs",
            key=config.pipeline_id.encode(),
            value=config.model_dump_json().encode(),
            callback=self._delivery_cb,
        )
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush()

    @staticmethod
    def _delivery_cb(err, msg) -> None:
        if err is not None:
            logger.error("Delivery failed: %s", err)
