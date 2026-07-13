"""AppDynamics lifecycle plugin."""

from collectors.plugin import AdapterPluginCollector


class AppDynamicsPlugin(AdapterPluginCollector):
    """Run an injected AppDynamics source adapter through the standard lifecycle."""

    @property
    def name(self) -> str:
        return "appdynamics"
