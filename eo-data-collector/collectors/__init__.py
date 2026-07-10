"""Collector contracts and implementations."""

from collectors.base import Collector
from collectors.kafka import KafkaCollector

__all__ = ["Collector", "KafkaCollector"]
