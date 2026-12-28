# Nifi OpenTelemetry Extension

## Introduction

This extension aims to add OpenTelemetry traces to a NiFi deployment

## NiFi version compatibility

Each release line of this extension supports one version of Apache NiFi. Choose the extension version by your NiFi version:

| Extension version | Supported NiFi version | Java bytecode | Notes                                                                 |
|-------------------|------------------------|---------------|-----------------------------------------------------------------------|
| `1.4.1`           | 1.22.0                 | 8             | **The last version that supports NiFi 1.x.**                          |
| `2.0.X`           | 2.12.0                 | 21            | Every 2.0.X release supports NiFi 2.12.0. NiFi 1.x is not supported.  |
| `2.1.X` (future)  | a later NiFi 2.X       | not decided   | Will be started when a later NiFi 2.X version needs to be supported.  |

- The extension may work with other NiFi versions, but only the versions in the table are supported.
- One release never supports two versions of the NiFi API at the same time.


## Build and add extensions

To build this extension project, run `./gradlew build`. You can find the resulting jar file in `build/libs/`.

To add the extension to the instrumentation agent:

1. Copy the jar file to a host that is running an application to which you've attached the OpenTelemetry Java instrumentation.
2. Modify the startup command to add the full path to the extension file. For example:

   ```bash
   java -javaagent:path/to/opentelemetry-javaagent.jar \
        -Dotel.javaagent.extensions=build/libs/otel-nifi-extension-1.0-0-all.jar
        -jar myapp.jar
   ```

Note: to load multiple extensions, you can specify a comma-separated list of extension jars or directories (that
contain extension jars) for the `otel.javaagent.extensions` value.

### Adding the extension through NiFi conf file

You can load the example using NiFi's `bootstrap.conf` file together with the OpenTelemetry agent in the following way:

```yaml
java.arg.20=-javaagent:/opt/nifi/nifi-current/conf/opentelemetry-javaagent.jar # path to agent jar
java.arg.21=-Dotel.service.name=nifi
java.arg.22=-Dotel.traces.exporter=otlp
java.arg.23=-Dotel.exporter.otlp.endpoint=http://grafana:4318 # collector endpoint
java.arg.24=-Dotel.exporter.otlp.protocol=http/protobuf # collector protocol
java.arg.25=-Dotel.javaagent.extensions=/opt/nifi/nifi-current/conf/otel-nifi-extension.jar

# Following are optional debug flags
java.arg.26=-Dotel.javaagent.logging=application
java.arg.27=-Dotel.javaagent.debug=true
```

## Configuration options
| System property                                                  | Type | Default                   | Description                                                                                                                                                                                                                                                    |
|------------------------------------------------------------------|------|---------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `otel.instrumentation.nifi.external-propagation-processors`      | List | `GetWMQ`                  | A list of processors for which the external active context is used when a flow file is created / read without context                                                                                                                                          |
| `otel.instrumentation.nifi.use-links-processors`                 | List | []                        | A list of processors for which when a FlowFile is created/cloned from another flow file, the child span will be set as a link and not a direct child. Useful for split use cases                                                                               |
| `otel.instrumentation.nifi.external-propagation-thread-prefixes` | List | `ListenHTTP`              | A list of thread names for which the external active context is used when a flow file is created / read without context. Useful for input processors that get messages on a different thread for which the `external-propagation-processors` flag doesn't work |

The options can also be set as environment variables (`OTEL_INSTRUMENTATION_NIFI_USE_LINKS_PROCESSORS`, ...), in the
agent's configuration file, or in declarative configuration under `instrumentation/development: java: nifi:`
(`external_propagation_processors`, `use_links_processors`, `external_propagation_thread_prefixes`). An empty list
cannot be set through system properties or environment variables; it falls back to the default.

## Metrics

The extension measures the heap that each processor allocates and exports it through the agent's metrics exporter
(`otel.metrics.exporter`, not `none`). The JVM has no per-component heap accounting, so the numbers come from the
allocation counter of the thread that runs the processor: the bytes allocated between entering and leaving
`onTrigger`. This is allocation, garbage included, not live heap. Allocation on threads that a processor starts
itself is not counted.

| Metric                             | Type      | Unit | Description                                                                                                                                                                                  |
|------------------------------------|-----------|------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `nifi.processor.allocated`         | Counter   | `By` | Heap allocated while the processor runs. Use `rate()` for bytes per second.                                                                                                                  |
| `nifi.processor.trigger.allocated` | Histogram | `By` | Heap allocated by one `onTrigger`, in buckets from 1 KB to 4 GB. Large records show up in the tail.                                                                                         |
| `nifi.processor.working_set`       | Gauge     | `By` | The most heap that one trigger had allocated at any moment since the last export, running triggers included (concurrent triggers of one processor are added up). 0 when idle. Close to what a trigger holds in memory when it keeps its data in memory. |

Attributes: `nifi.processor.id`, `nifi.processor.name`, `nifi.processor.type`, `nifi.process_group.id`,
`nifi.process_group.name`. Only processors are measured, not ports or funnels.

The first trigger of a processor on a new JVM can allocate a lot (class loading and initialization of what it uses).

## Tags Options
You can stop tracing a single processor at runtime by adding the `NoOTEL` tag **anywhere** in that
processor's **name** on the canvas

| Tag      | Effect                                                          | Example name              |
|----------|-----------------------------------------------------------------|---------------------------|
| `NoOTEL` | Do not create spans for this processor (per-processor opt-out)  | `UpdateAttribute[NoOTEL]` |

## Local test stack

`docker/compose.yml` starts Apache NiFi 2.12.0 (served over plain HTTP, see the compose file) with the agent and this extension, an S3-compatible object store, Apache Kafka, plus
Grafana Alloy, Tempo, Prometheus and Grafana. Spans go NiFi -> Alloy -> Tempo, and you explore them in Grafana
(Explore > Tempo). Metrics go NiFi -> Alloy -> Prometheus (OTLP, every 5 s); the Grafana dashboard "NiFi processor
memory" shows the heap allocation of each processor next to the JVM heap and GC time, and the object count of the
byte-budget flow's input bucket (scraped from the object store, about a minute behind).

```bash
./gradlew stageDockerAssets
docker compose -f docker/compose.yml up -d
```

NiFi: http://localhost:8080/nifi (no authentication). Grafana: http://localhost:3000 (dashboard at
http://localhost:3000/d/nifi-processor-memory). Prometheus: http://localhost:9090.

Provision small flows and send test data to them (for exploring spans in Grafana):

```bash
scripts/nifi-flows provision all     # chain, no-otel, split, listen-http, external, s3
scripts/nifi-flows send chain -n 5
scripts/nifi-flows help
```

`./gradlew integrationTest` runs the same stack through Testcontainers and checks the spans in Tempo (needs Docker).

## Embed extensions in the OpenTelemetry Agent

To simplify deployment, you can embed extensions into the OpenTelemetry Java Agent to produce a single jar file. With an integrated extension, you no longer need the `-Dotel.javaagent.extensions` command line option.

For more information, see the `extendedAgent` task in [build.gradle](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/main/examples/extension/build.gradle#:~:text=extendedAgent).
