# NYC Taxi Data Platform — architecture diagrams

These SVG and C4-PlantUML views document the earlier Compose deployment. See the [main README](../../README.md#architecture) for the current Kubernetes architecture and feature-serving flow.

![Layered system architecture overview](platform-overview.svg)

| Level | Diagram | Scope |
| --- | --- | --- |
| C1 · System Context | [SVG](NYC_Taxi_C4_Context.svg) · [PlantUML source](01-system-context.puml) | Users, NYC Taxi data sources, and the platform boundary |
| C2 · Containers | [SVG](NYC_Taxi_C4_Containers.svg) · [PlantUML source](02-containers.puml) | Compose services, platform layers, and their main connections |
| C3 · Batch Engine | [SVG](NYC_Taxi_C4_Batch_Components.svg) · [PlantUML source](03-batch-engine.puml) | Spark batch pipeline modules |
| C3 · Streaming Engine | [SVG](NYC_Taxi_C4_Streaming_Components.svg) · [PlantUML source](04-streaming-engine.puml) | Flink parsing, clean topics, and online feature computation |

Render the C4 sources with PlantUML 1.2026.10 or later. C4-PlantUML and Font Awesome 5 sprites are loaded from PlantUML's standard library:

```bash
java -jar plantuml.jar -tsvg assets/architecture/*.puml
```

The C3 diagrams are focused views of individual application containers. Feast Offline and Online servers are shown as separate containers in C2.
