"""ServiceNow lifecycle plugin."""

from collectors.plugin import AdapterPluginCollector


class ServiceNowPlugin(AdapterPluginCollector):
    """Run an injected ServiceNow source adapter through the standard lifecycle."""

    @property
    def name(self) -> str:
        return "servicenow"
