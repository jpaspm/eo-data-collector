"""Collector contracts and implementations."""

from collectors.base import Collector
from collectors.kafka import KafkaCollector
from collectors.plugin import CollectorPlugin, CollectorPluginConfig, CollectorServices
from collectors.registry import CollectorFramework, CollectorRegistry

__all__ = ["Collector", "CollectorFramework", "CollectorPlugin", "CollectorPluginConfig", "CollectorRegistry", "CollectorServices", "KafkaCollector"]
