<p align="center">
  <img src="EventFlow.png" alt="EventFlow Logo" width="700">
</p>

# EventFlow 

EventFlow is an event-driven reactive big data architecture built to ingest high-velocity live data streams, apply semantic tokenization and classification rules via embedded machine learning models, and dynamically dispatch real-time events to distributed systems. 

The platform leverages a fully decoupled microservices pattern using **Quarkus** as the low-latency core platform, **Apache Kafka** as the streaming event backbone, **Apache Flink** for continuous stream analytics, **Redis** for transient state tracking, and **ScyllaDB** as the high-throughput persistent storage tier. 

## End-to-End System Architecture & Data Flow 

The platform handles live data processing pipelines over a distributed event matrix. The underlying reactive event loop operates as follows:

```
                  [ Ollama Telemetry Simulator Module ]
                                │
                                ▼ (Topic: eventflow.ingress)
                   [ bus: IngressMultiplexerWorker ]                                │
                                ▼ 
                         [ APACHE KAFKA ] ◄────────────────────────────────────────────────────┐
                                │                                                              │
                                ▼ (Source Stream Consumer)                                     │ (Sink Categorized Record)
  +────────────────────────────────────────────────────────────────────────────────────────+   │
  | APACHE FLINK (Real-Time Complex Event Processing Engine)                               |   │
  |                                                                                        |   │
  |  1. Ingests Raw Streaming Rows from Kafka Sources                                      |   │
  |  2. Evaluates Payloads using Native Classifiers (`nlp` Module Engine: WEKA / ONNX)     | ──┘
  |  3. Future Roadmap: Executes State-Backed Window Queries for Real-Time Anomaly Detection|
  +────────────────────────────────────────────────────────────────────────────────────────+
                                │
                                ▼ (Triggering Evaluated Flow Action Handlers)
        ┌───────────────────────┼───────────────────────┐
        │                       │                       │
        ▼ [ACTION: CRM]         ▼ [ACTION: ALERT]       ▼ [ACTION: SAVE]
  [ JMS / AMQP Artemis ]  [ UI Live Dashboard ]   [ Storage Tier (ScyllaDB) ]
```

### 1. Ingestion & Rule Provisioning 

Dynamic routing Flows configured directly through the UI form the configuration framework for the data ingestion layer. Data streams are pushed via the user interface to simulate live event traffic into Apache Kafka. 
### 2. Real-Time Distributed Analytics (Apache Flink) 

Continuous record payloads are immediately ingested by **Apache Flink** (`DataStreamJob`). Flink hooks directly into the `nlp` package infrastructure to process text tokens, run vectorization configurations, and attach semantic model classifications on the fly before sinking records back to intermediate Kafka topologies. Flink state stores host the hooks required for future sliding-window logic and anomaly detection. 
### 3. Reactive Post-Processing Action Dispatchers 

Once Flink tags incoming payloads, specialized microservice consumer blocks evaluate active definitions matching the Flow properties and execute decoupled target routines: 
- **CRM/External Routing:** Dispatches the data record using standard `JmsService` messaging straight into target corporate endpoints. 
- **ALERT Triggers:** Pushes automated analytical alerts over a reactive server bridge directly into the front-end dashboard viewport. 
- **SAVE Persistence:** Commits full records into an immutable, distributed multi-node **ScyllaDB** storage network (or any **Cassandra-compliant NoSQL architecture**) engineered for sub-millisecond, column-oriented high-volume queries. 
- WebSocket
---- 
## Multi-Module Package Layout & Responsibilities 

The codebase architecture is explicitly segregated into distinct Maven modules matching their underlying runtime profiles:

```
├── core/ # System-Wide Shared Domain & Domain Utilities (Standalone) 
├── bus/ # Quarkus Master Execution, REST Gateways & Single Page App 
├── nlp/ # Analytical Model Construction & Tokenization Runtimes 
├── flink/ # Apache Flink Stream Analytics Logic
└── simulator/ # Local Decoupled LLM Event Stream Generator (Ollama / Gemma4)
```

### 1. `core` 

Module (Shared Types & Foundational Domain) An isolated standalone core package that contains no direct framework bindings. It serves as the single source of truth for database schemas and communication models across every runtime. 
- `entities/`: Models core domain objects including `DataRecord.java`, `Flow.java`, `FailedRecord.java`, `TrainingJob.java`, and lifecycle state enumerations (`JobStatus.java`). 
- `util/`: Houses cryptographic ID engines (`Ulid.java`), and payload serialization views (`SerializationViews.java`). 

### 2. `bus` Module (Quarkus Orchestrator & Single Page Application) 

Built on **Quarkus**, this module acts as the control plane, management gateway, and presentation coordinator. 
- **Single Page Application (SPA):** Serves the interactive `index.html` frontend dashboard natively from its web-root directory, handling multi-tab telemetry from a unified package. 
  - `resources/`: Low-latency REST endpoints exposing ingestion wrappers, flow rules management (`FlowResource.java`), error remediation control center tracking (`DlqResource.java`), and model training hooks (`ModelResource.java`). 
  - `cache/`: High-performance state-tracking caches. Manages out-of-band configurations and pipeline state lifecycles:
  - `FlowStore.java`: Tailored for true real-time reactive sync. Leverages an in-memory `ConcurrentHashMap` synchronized via a **compacted Kafka log broadcast architecture** (`flow-sync` channel) to maintain ultra-low latency, non-blocking flow configuration evaluations.
  - `DlqCache.java`: Coordinates persistent dead-letter remediation. Maps transient error contexts received via `@Incoming` Kafka streams into individual, structured entity keys via the application's underlying `CacheService` Redis tier. Ensures bulk operator actions (`Dismiss` / `Replay`) persist transparently across local live-reload cycles and container orchestration failures.
  - `ModelStore.java`: Bridges local model deployment lifecycles directly with distributed S3 bucket layers.
  - `RedisStateRepository.java`: Manages asynchronous execution tokens and long-running pipeline processing metadata records.
  - `service/`: Infrastructure adapter implementations including `ScyllaService.java` (pluggable with alternative Cassandra layers), `CacheService.java` (Redis wrapper abstractions), and `JmsService.java` for asynchronous operations.
  - `workers/`: Contains background reactive components, including ModelTrainingWorker.java and the IngressMultiplexerWorker.java which dynamically copies, caches regex patterns, and fans out edge events directly into Flink ingestion channels. 

### 3. `nlp` Module (Analytical Machine Learning Architecture) 

An isolated computing core packed with text-processing strategies, neural layers, and classification configurations. 
- `pipeline/`: Powers natural language extraction pipelines. It orchestrates structural wrappers (`ZemberekPipeline.java`) and incorporates our specialized linguistic preprocessor (**`TurkishTextNormalizer.java`**) to resolve complex grammar token states. 
- `tokenizer/`: Handles tensor conversions, including our dedicated subword tokenizer engine (`BertTokenizer.java`). 
- `classifier/`: Local deeply-quantized deep learning neural runtimes (`OnnxTextClassifier.java`) and training configuration components. Includes our dedicated combinatorial **`HyperparameterTuner.java`** to automate algorithmic matrix grid optimization.  

### 4. `flink` Module (Distributed Real-Time Stream Processing) 
- `DataStreamJob.java`: Defines the distributed processing graphs for Apache Flink. It configures the pipeline to hook directly into live Kafka queues, stream raw unstructured log strings, assign tags using pre-compiled classification wrappers, and cleanly write metadata records out to reactive sinks. 

### 5. simulator Module (Local LLM Telemetry Simulator)
An isolated execution module configured to query a local gemma4 deployment via Ollama's API. It maps simulated customer comment streams into DataRecord payloads and publishes them asynchronously to the edge network interface.

## Pluggable Infrastructure Stack 

To remain cloud-agnostic and highly adaptive, the infrastructure layer utilizes standardized communication interfaces: 
- **Object Storage Interface:** Model binary distribution and metadata storage utilize S3-compliant APIs. While the default stack deploys with a **MinIO** server container, it can seamlessly swap with any **Amazon S3-compatible cloud storage** bucket without requiring modifications to the Java code. 
- **Persistent Database Interface:** Large-scale time-series records are written via Cassandra drivers. The production profile targets a high-performance **ScyllaDB** cluster, but the system can seamlessly shift to **Apache Cassandra** or any compatible NoSQL ring deployment. - 

## Asynchronous Training Lifecycle & Telemetry

To keep the user interface responsive during intensive classifier training, EventFlow processes model execution entirely out-of-band:

1. **Non-Blocking Ingress:** When a training dataset is submitted, the system commits an initial state tracking token to Redis, broadcasts a training command to Kafka, and immediately returns a `202 Accepted` job ID to the client.
2. **Real-Time Telemetry:** The frontend application listens to this job ID by polling the status endpoint, dynamically pulling execution phase mutations straight from the Redis cache layer to update progress indicators.
3. **Background Processing & Artifact Sink:** A decoupled background worker consumes the training event from Kafka, passes the dataset through the `nlp` training pipeline, generates performance metrics, and archives the final model binaries to the S3-compatible object storage tier.
4. **State Resolution:** Upon successful compilation, the worker updates the job status in Redis and attaches the evaluation matrix, signaling the frontend to expose the newly trained model variant for active pipeline deployment.

## Orchestration & Local Deployment 

All environmental resource boundaries, database dependencies, Kafka topic ecosystems, and storage buckets are declared in a multi-container **Docker Compose** environment.
### 1. Automation & Infrastructure Shell Scripts

To streamline local development, the repository includes a suite of self-healing automation tools located in the root directory:

- **`./start`**: Automatically spins up the full Docker container matrix and deploys a self-healing wait loop that monitors live infrastructure ports (`9092`, `9042`, `9200`) before triggering schema generation.
    
- **`./init`**: Executed automatically by the start runner. Bootstraps Kafka ingestion topics, compiles the multi-node ScyllaDB column-family keyspaces, and handles MinIO public download bucket permissions.
    
- **`./submitJob`**: Compiles and safely transfers the analytics engine binary directly into the active Flink JobManager node, automatically stopping and tearing down any conflicting active topologies before scaling parallelism execution counters.
    
- **`./compose-watch`**: A native terminal-based live diagnostics panel that polls container states, color-codes infrastructure conditions, and streams aggregated logs cleanly to a single console window.

- **`./simulate`**: A local bash script that compiles the upstream core dependencies and launches the isolated Java-backed Ollama simulation loop to begin pumping synthetic data streams into the pipeline.

### 2. Local Startup Flow

To build and initialize the entire integrated ecosystem automatically:

```bash
./start
```

To spin up the Quarkus API Engine alongside its embedded Single Page Application with active hot-reload capabilities:

```bash
cd bus
quarkus dev
```

### 3. Service Management Portal

The environment includes a unified **Homepage** landing application container that maps directly to the host's runtime socket. Once the infrastructure is running, you can open your browser to access a consolidated local hub:

- **EventFlow Dashboard:** `http://localhost:8080` (Main UI panel for controlling dynamic Flow routing streams, viewing live logging paths, and triggering Weka training queues).
    
- **Quarkus Dev Console:** `http://localhost:8080/q/dev-ui` (To inspect active extension configurations and hot-reload trace status during development cycles).

- **Infrastructure Landing Hub:** `http://localhost:3000` Access the underlying environment overview, allowing you to instantly jump into your deep management portals—including **Kafka-UI** for stream inspection, **MinIO Console** for artifact storage analysis, and **RedisInsight** for live cache verification. 

---
## License

Copyright 2026 Seyhmus Inci

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
