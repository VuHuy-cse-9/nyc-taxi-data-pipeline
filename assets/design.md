# Architecture diagram style

The **Architecture** page is the entry point for the NYC Taxi platform. A reader should be able to identify a technology by its logo, see where it runs, and follow a request or data operation by reading the arrows. Use the component pages for DAG tasks, topic names, schemas, window settings, and deployment steps. [Editable diagram](architecture.drawio) · [Rendered overview](architecture.png)

## Arrange the page by deployment

- Place **Customer sources** and **Platform consumers** on the left, outside Kubernetes. Represent the customer systems with one database cylinder labeled **DB**. Use actor symbols for ML consumers, Product / Data Analysts, and SRE / Dev.
- Give the on-prem Kubernetes cluster the largest rectangle. Put its logo and cluster name at the upper left. Inside, use pastel rectangles with square corners for platform responsibilities. Include the namespace names in each heading, as in **Streaming · debezium-ns / confluent / flink**.
- Put orchestration and streaming near the top, storage and consumer-facing services in the middle, and operations below. Leave space between groups for labeled connections.
- Place Compose-hosted services such as Spark, MinIO, and Harbor in a separate Docker Compose boundary. Align each with the Kubernetes workload it communicates with.
- Mark a planned deployment in the destination group heading. Redis appears beside PostgreSQL under **Storage · data-platform (Redis migration planned)**. Remove the qualifier once Redis runs there.

## Draw components and connections

Use the technology’s logo at its original aspect ratio, directly on the group background, with its name centered underneath. Move the name above the logo when a route leaves the lower edge, as at Spark and NGINX Ingress. Use a 76–90 unit frame for compact marks and a 134–160 unit width for wide wordmarks. Size single-service groups around the heading, logo, and caption, as in Orchestration. Keep descriptions off technology nodes. Use small labeled rectangles for callable interfaces such as **Offline API** and **Online API**.

Label **every arrow** with a short present-tense action. Read it as *source → action → target*. The arrowhead points to the target of the action, including when the source is reading or subscribing. For example, **Flink → subscribes to topics → Kafka** and **Feast → reads online features → Redis**. Give separate actions separate arrows when both matter to the workflow.

Use thin purple orthogonal lines with open arrowheads. Place each action beside a straight segment with a visible gap between the letters and the stroke. Keep the label background transparent so it cannot hide another route. Give parallel flows separate lanes and separate attachment points. Route long connections through the gaps between groups. Where independent routes must cross, use a perpendicular crossing with the draw.io **Gap** line jump. Leave enough clearance around logos and arrowheads to trace each connection at overview zoom.

## Show how consumers enter

All three consumer paths cross the cluster boundary through **NGINX Ingress**. Draw the gateway once and branch to the relevant interfaces inside the cluster.

| External actor | Route after NGINX Ingress |
|---|---|
| ML consumers | Offline API or Online API → Feast → PostgreSQL for historical features or Redis for online features |
| Product / Data Analysts | Apache Superset |
| SRE / Dev | Grafana, Kibana, or Jenkins UI |

## Match the draw.io settings

| Element | Style |
|---|---|
| Canvas and title | White canvas. Left-aligned title in bold Helvetica, size 36, `#191919`. |
| Cluster boundary | White fill and a thin `#303030` outline. |
| Group headings | Upper left, bold Helvetica, size 20, `#922EAC`. Use a 1-unit `#AA55C4` outline around each group. |
| Technology and actor names | Helvetica, size 19, `#171717`. |
| Connectors | Line `#A33CC3`, width 1.5, open arrowhead size 10. Action labels in Helvetica, size 16, `#87289F`. |

| Group | Fill | Group | Fill |
|---|---|---|---|
| Customer sources and consumers | `#F4FAF2` | Docker Compose | `#FBFCFA` |
| Orchestration | `#FFF4E4` | Streaming | `#F7EFFC` |
| Analytics | `#FFF9DD` | Storage | `#FFF5F5` |
| Feature serving | `#EEF9EF` | Delivery | `#EDF8EF` |
| Monitoring | `#F6EFF9` | Logging | `#F8EFFA` |

After editing, export the Architecture page and inspect it at the size readers will see. Trace one batch job, one streaming event, and one request from each consumer group. Inspect the Kafka return paths, the two Feast storage reads, and the Ingress branches at 100% zoom. Check that every action reads in the arrow’s direction and that labels clear connectors, arrowheads, group borders, logos, and other text.
