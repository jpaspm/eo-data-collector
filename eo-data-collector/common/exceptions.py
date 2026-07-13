"""Domain exceptions exposed by the framework."""


class FrameworkError(Exception):
    """Base exception for expected framework failures."""


class ConfigurationError(FrameworkError):
    """Raised when application configuration is invalid."""


class CollectionError(FrameworkError):
    """Raised when a collector cannot produce a valid result."""


class ExternalServiceError(CollectionError):
    """Raised after a retried AWS or source-service operation fails."""


class CircuitOpenError(ExternalServiceError):
    """Raised when a circuit breaker rejects an operation during its cool-down."""


class ExecutionTimeoutError(FrameworkError):
    """Raised when there is insufficient Lambda time to begin another stage."""
