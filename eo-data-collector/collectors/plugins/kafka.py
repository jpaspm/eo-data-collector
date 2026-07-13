"""Kafka lifecycle plugin."""

from collectors.plugin import AdapterPluginCollector


class KafkaPlugin(AdapterPluginCollector):
    """Run an injected Kafka source adapter through the standard lifecycle."""

    @property
    def name(self) -> str:
        return "kafka"
