# Sequence Diagrams

## Successful execution

```mermaid
sequenceDiagram
    participant L as Lambda Handler
    participant O as Orchestrator
    participant C as Configuration Loader
    participant R as Plugin Registry
    participant P as Collector Plugin
    participant D as DQ Engine
    participant U as Upload Adapter

    L->>O: execute(event, ExecutionContext)
    O->>C: load enabled collectors
    O->>R: discover and create plugin
    O->>P: initialize(config, services)
    O->>P: collect(event) [retry]
    O->>P: validate(result) [retry]
    P->>D: evaluate configured rules
    O->>O: render JSON, CSV, HTML reports
    O->>P: upload(result) [retry]
    P->>U: upload
    O->>P: shutdown()
    O-->>L: ExecutionSummary
```

## Timeout and graceful shutdown

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant X as ExecutionContext
    participant P as Collector Plugin

    O->>X: ensure_time_remaining(stage)
    alt insufficient time
        X-->>O: ExecutionTimeoutError
        O->>O: record timed_out result
        O->>O: skip remaining enabled collectors
    else time available
        O->>P: execute lifecycle
    end
    O->>P: shutdown() in finally
```
