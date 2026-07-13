"""Splunk lifecycle plugin."""

from collectors.plugin import AdapterPluginCollector


class SplunkPlugin(AdapterPluginCollector):
    """Run an injected Splunk source adapter through the standard lifecycle."""

    @property
    def name(self) -> str:
        return "splunk"
