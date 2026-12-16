# SPEC

Tracking work and notes for modernizing this fork of otel-nifi-extension.

## Fixed constraints (do not change)

- Java 25, Gradle 9.9.4.
- OpenTelemetry Java Agent and SDK dependencies are at the latest versions.

## Done

- Removed use of `io.opentelemetry.javaagent.bootstrap.internal.AgentInstrumentationConfig`
  (no longer exists in the agent) from
  `src/main/java/io/opentelemetry/javaagent/instrumentation/nifi/v1_22_0/ProcessSessionSingletons.java`.
  The three lists are now `Collections.emptyList()`.

## TODO

- [ ] **Re-implement configuration lookup** replacing `AgentInstrumentationConfig`.
  The three lists in `ProcessSessionSingletons` are empty placeholders, so behavior differs from before:

  | Field | Config key | Old default |
  |---|---|---|
  | `externalPropagationProcessors` | `otel.instrumentation.nifi.external-propagation-processors` | `["GetWMQ"]` |
  | `useLinksProcessors` | `otel.instrumentation.nifi.use-links-processors` | `[]` |
  | `externalPropagationThreadPrefixes` | `otel.instrumentation.nifi.external-propagation-thread-prefixes` | `["ListenHTTP"]` |

  Impact while empty: no processor is treated as external-propagation, no processor uses span
  links, and no thread prefix is treated as external propagation. The old `GetWMQ` and
  `ListenHTTP` defaults are not applied.
  Candidate replacement: the public declarative or `InstrumentationConfig` API in the current agent (to be investigated).

## Goal: prove the library works as is

Before upgrading to Apache NiFi 2.12.0 (later, not now), show that the extension, as documented in
`README.md`, creates OpenTelemetry spans for NiFi processors on the NiFi version it targets
(1.22.0). No large changes to the library until this is proven.

## Test stack (`docker/`)

`docker/compose.yml` runs four services. Versions are pinned (no `latest`):

| Service | Image | Role |
|---|---|---|
| `nifi` | `apache/nifi:1.22.0` (Java 11) | Runs with the agent and this extension. HTTP on 8080, no authentication. |
| `alloy` | `grafana/alloy:v1.23.0` | OTLP receiver (4317 gRPC, 4318 HTTP), forwards traces to Tempo. `docker/alloy/config.alloy` |
| `tempo` | `grafana/tempo:2.10.11` | Trace storage, single binary, data in tmpfs. `docker/tempo/tempo.yaml` |
| `grafana` | `grafana/grafana:13.4.0` | Explore traces. Anonymous admin, Tempo datasource provisioned. |

- Tempo 3.x was not used: it is a re-architecture, and 2.10.x has the simple single-binary mode.
- NiFi gets the agent settings by appending `docker/nifi/bootstrap-otel.conf` (`java.arg.20+`) to
  `conf/bootstrap.conf` at container start, as in the README. Additions to the README settings:
  `otel.metrics.exporter=none` and `otel.logs.exporter=none` (Alloy only has a traces pipeline).
  The endpoint is `http://alloy:4318`, not the README's `http://grafana:4318`.
- The agent and extension jars are staged by `./gradlew stageDockerAssets` into
  `build/docker-assets/` (`opentelemetry-javaagent.jar`, `otel-nifi-extension.jar`).
- Manual use: `./gradlew stageDockerAssets && docker compose -f docker/compose.yml up -d`.
  NiFi at http://localhost:8080/nifi, Grafana at http://localhost:3000 (Explore > Tempo).

## Tests (`src/integrationTest/java/.../nifi/it`)

Run with `./gradlew integrationTest` (needs Docker; not part of `build`/`check`). Testcontainers
`ComposeContainer` starts `docker/compose.yml` on free host ports. Tests build flows through the NiFi
REST API and read spans back from Tempo. Container logs are written to `build/integration-logs/`.

| Test | Checks |
|---|---|
| `javaAgentIsAttachedToNiFi` | NiFi log has the agent version line. |
| `grafanaHasWorkingTempoDatasource` | Grafana's provisioned Tempo datasource reports healthy. |
| `everyProcessorInAFlowGetsASpanInTheSameTrace` | `GenerateFlowFile -> UpdateAttribute -> LogAttribute` gives 3 spans in one trace, named `<Type>:<name>`, parent chain Generate -> Update -> Log, `nifi.*` attributes, `service.name=nifi`. |
| `processorTaggedNoOtelGetsNoSpan` | A processor with `NoOTEL` in its name has no span; the others still do. |

## Temporary change: Java 8 bytecode

`compileJava` uses `options.release.set(8)` (was 25). NiFi 1.22.0 runs on Java 11 (checked in the image:
Temurin 11.0.19), so Java 25 bytecode cannot load. Java 8 bytecode runs on Java 11 and matches NiFi 1.x's
minimum. `javac` 25 prints "source value 8 is obsolete" warnings. Restore when moving to NiFi 2.12.0 (Java 21+).

## Status

- [x] Stack comes up and `./gradlew integrationTest` passes (4 tests, ~1.5 min).
- [ ] The three config options are not tested: the lists are still empty placeholders (see TODO above).
- [ ] Not covered yet: processors that use `session.get(int)`/`get(FlowFileFilter)`, merge/split, clone,
  Kafka processors, error status from `ComponentLog.error`.
