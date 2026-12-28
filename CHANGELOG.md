# Changelog

## 2.0.0

For Apache NiFi 2.12.0 (Java 21), which all 2.0.X releases support. Changes from
[#2](https://github.com/bookworm-jimm/otel-nifi-extension/pull/2).

### Breaking

- NiFi 1.x is not supported any more. 1.4.1 is the last version that supports it (NiFi 1.22.0).
- The JAR contains Java 21 bytecode (before: Java 8).

### Changed

- Kafka tracing works with the NiFi 2.x processors `ConsumeKafka` and `PublishKafka`. It replaces the instrumentation of
  the NiFi 1.x Kafka processors.
  - `ConsumeKafka` continues the trace found in the record headers. A flow file made from records of several traces
    (Processing Strategy `DEMARCATOR`) gets a link to each of them.
  - `PublishKafka` writes the trace context of the flow file into the record headers, also when the processor has the
    `NoOTEL` tag.
- The local test stack runs NiFi 2.12.0 over plain HTTP and has an Apache Kafka broker. `scripts/nifi-flows` supports
  Kafka flows.

### Fixed

- Publishing to Kafka no longer leaves the trace context of the flow file active on the NiFi thread.
- The bundled Jackson is 2.22.3 (before: 2.15.2), without the HIGH vulnerabilities listed under 1.4.1.

### Known issues

- `ConsumeKafka` with Processing Strategy `RECORD` does not continue the trace from the record headers.

## 1.4.1

For Apache NiFi 1.22.0. Changes from [#1](https://github.com/bookworm-jimm/otel-nifi-extension/pull/1).

### Fixed

- Spans of processors listed in `otel.instrumentation.nifi.use-links-processors` were lost. They are now exported,
  with links to the spans of the flow files they came from.
- After a session with two or more flow files, a flow file span could stay active on the NiFi thread, and later work on
  that thread (for example a `ListenHTTP` request) was recorded in the wrong trace.
- README: the default of `otel.instrumentation.nifi.external-propagation-thread-prefixes` is `ListenHTTP`.

### Changed

- Built with and tested against OpenTelemetry Java agent 2.34.0 (before: 2.15.0) and SDK 1.68.0 (before: 1.49.0).
- Options are read through the agent's declarative configuration API, because current agents no longer have the old
  one. The system properties and environment variables keep their names.
- Building the extension now uses Java 25 and Gradle 9.9.4. The JAR itself still contains Java 8 bytecode.

### Added

- Options can also be set in a declarative configuration file, under `instrumentation/development: java: nifi:`.
- The option values in use are written to the log at startup.
- Local test stack (`docker/compose.yml`): NiFi with the agent and this extension, an S3-compatible object store,
  Grafana Alloy, Tempo and Grafana. `scripts/nifi-flows` creates test flows and sends data to them.
- Docker-based integration tests (`./gradlew integrationTest`) and unit tests.
- GitHub Actions: build and Trivy scan for pushes to `main` and `develop` and for pull requests, and a manual release
  workflow.

### Known issues

- The JAR bundles Jackson 2.15.2 (through the NiFi 1.22.0 dependencies), for which Trivy reports 7 HIGH
  vulnerabilities.
