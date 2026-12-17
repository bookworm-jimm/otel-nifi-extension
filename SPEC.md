# SPEC

Tracking work and notes for modernizing this fork of otel-nifi-extension.

## Fixed constraints (do not change)

- Java 25, Gradle 9.9.4.
- OpenTelemetry Java Agent and SDK dependencies are at the latest versions.

## Done

- Replaced `io.opentelemetry.javaagent.bootstrap.internal.AgentInstrumentationConfig` (gone from the
  agent) in `ProcessSessionSingletons` with
  `DeclarativeConfigUtil.getInstrumentationConfig(GlobalOpenTelemetry.get(), "nifi")` and
  `getScalarList(...)`. See "Configuration options" below.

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
| `extensionOptionsAreReadFromConfiguration` | The extension logs the three option values it read; they are the non-default ones from `bootstrap-otel.conf`. |
| `listenHttpContinuesTheCallersTrace` | `external-propagation-thread-prefixes=Listen`: a POST with a `traceparent` header to ListenHTTP gives a span named `Listen` (the prefix) in the caller's trace, followed by the next processor's span. |
| `splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested` | `use-links-processors=SplitText`: each of the 3 splits is a root span in its own trace with a link to the original trace. |

## Temporary change: Java 8 bytecode

`compileJava` uses `options.release.set(8)` (was 25). NiFi 1.22.0 runs on Java 11 (checked in the image:
Temurin 11.0.19), so Java 25 bytecode cannot load. Java 8 bytecode runs on Java 11 and matches NiFi 1.x's
minimum. `javac` 25 prints "source value 8 is obsolete" warnings. Restore when moving to NiFi 2.12.0 (Java 21+).

## Status

- [x] Stack comes up and `./gradlew integrationTest` passes (4 tests, ~1.5 min).
- [x] The three config options are read from configuration (log line test). Behavior is tested for
  `external-propagation-thread-prefixes` and `use-links-processors`.
- [ ] `external-propagation-processors`: the value is read, but its behavior is not tested. It only has an
  effect when a processor creates a flow file in `onTrigger` while an agent span is already current
  (e.g. a JMS/Kafka consumer); no simple standard-processor flow does that.
- [ ] Not covered yet: processors that use `session.get(int)`/`get(FlowFileFilter)`, merge/split, clone,
  Kafka processors, error status from `ComponentLog.error`.

## Configuration options

The agent no longer exposes `AgentInstrumentationConfig`. The extension now reads its options with
`DeclarativeConfigUtil.getInstrumentationConfig(GlobalOpenTelemetry.get(), "nifi")`
(`io.opentelemetry.instrumentation.api.incubator.config.internal`, already a `compileOnly` dependency).
The agent maps the declarative names to the documented flat names, so the README names still work:

| Declarative name (`instrumentation/development: java: nifi:`) | System property / env var | Default |
|---|---|---|
| `external_propagation_processors` | `otel.instrumentation.nifi.external-propagation-processors` / `OTEL_INSTRUMENTATION_NIFI_EXTERNAL_PROPAGATION_PROCESSORS` | `GetWMQ` |
| `use_links_processors` | `otel.instrumentation.nifi.use-links-processors` | empty |
| `external_propagation_thread_prefixes` | `otel.instrumentation.nifi.external-propagation-thread-prefixes` | `ListenHTTP` |

- An empty value cannot be configured through system properties or env vars: it falls back to the default.
  So `external-propagation-processors` cannot be set to "none" that way.
- The extension logs the values in use (INFO, `NiFi instrumentation config: ...`) when the first flow file is handled.
- Why not `SystemProperty.getList`: it only sees system properties and env vars, not the agent's
  `otel.javaagent.configuration-file` or declarative config files.

## Bug found and fixed: links never worked

With `use-links-processors` set, the span for a cloned/created flow file was lost ("No active span for flow file
found") because `SpanLinkTracker` used `VirtualField<Span, Set<SpanContext>>`. `Span` is an OpenTelemetry API type
the agent itself uses, so the agent cannot add a field to it: `VirtualField not found` at runtime
(`ExceptionInInitializerError` / `NoClassDefFoundError`), hidden by `suppress = Throwable.class` in the advice.
It also affected `ProvenanceReporter.join`. `SpanLinkTracker` now keeps the de-duplication set in a synchronized
`WeakHashMap<Span, Set<SpanContext>>`. Found by `splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested`.

## Exploring with the long-running stack: `scripts/nifi-flows`

Flows are defined once in `Flows.java` and used by both the tests and the CLI (`FlowsCli.java`).

```bash
./gradlew stageDockerAssets && docker compose -f docker/compose.yml up -d
scripts/nifi-flows provision all     # chain, no-otel, split, listen-http
scripts/nifi-flows send chain -n 5   # run GenerateFlowFile 5 times (on demand, never scheduled)
scripts/nifi-flows send listen-http  # POST with a new traceparent; prints the trace id
scripts/nifi-flows list | stop | start | delete <flow|all>
```

- Defaults match `docker/compose.yml`; override with `NIFI_URL`, `LISTEN_HTTP_URL`, `GRAFANA_URL`.
- NiFi's `conf/` is a volume, so flows survive `docker compose restart`/`up --force-recreate`. Use `down -v` to reset.
  The entrypoint replaces its `# BEGIN otel`/`# END otel` block in `bootstrap.conf` on every start.
- Tempo makes new traces searchable after roughly 10-30 s.

## Environment notes

- The host disk was 96% full during this work. NiFi's content repository logs "waiting for archive" when the disk is
  more than about half full; it recovered each time but runs were slow at times.

## TODO

- [ ] Resolve the README/code mismatch for `external-propagation-thread-prefixes`. `README.md` says the default is
  `ListenHTTP,Consume AMPQ` (note the `AMPQ` typo, probably meant `AMQP`). The code, before and after the
  `AgentInstrumentationConfig` replacement, defaults to `ListenHTTP` only
  (`ProcessSessionSingletons.externalPropagationThreadPrefixes`). Decide which is right, then fix the code or the
  README, and add a test for the default.

## Trial run against NiFi 2.12.0 (not adopted; compose reverted to 1.22.0)

Only `docker/compose.yml` was changed for the trial (image `apache/nifi:2.12.0`, Java 21.0.12, agent 2.34.0,
extension built as is). Result: the agent and the extension load with no errors, and 6 of 7 integration tests pass.

- [ ] **FAILED: `splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested`** (timeout after 3 minutes). SplitText
  produced one split (`fragment.count=1`) instead of three, and only one `LogAttribute` ran, so there were not three
  linked spans to find. Probable cause [INFERENCE, not checked]: the test flow (`Flows.java`, `split` flow) sets
  `GenerateFlowFile` with the property `generate-ff-custom-text`; NiFi 2.x probably renamed it (to `Custom Text`), so
  the property was ignored and the three input lines were never generated. A test-input problem, not an extension
  bug, until shown otherwise. Until fixed, `use-links-processors` is not shown to work on 2.12.0.
- [ ] **`external-propagation-processors` is untested** (on 1.22.0 and on 2.12.0). Only the value being read is
  checked. See "What is not proven" above.
- [ ] Not tried on 2.12.0: any processor type outside the simple test flows.
- [ ] To adopt 2.12.0 later: also restore `compileJava` to Java 25/release 25 (see "Temporary change: Java 8
  bytecode"; 2.12.0 runs Java 21), and fix the split test input above.

### Changes needed to run NiFi 2.12.0 over plain HTTP (recorded; reverted)

The 2.x image starts HTTPS only (port 8443, generated single-user login). `NIFI_WEB_HTTP_PORT` is ignored, and nothing
answered on 8080. `start.sh` re-applies the HTTPS settings, so they must be changed after its `prop_replace` calls and
before NiFi launches. Setting the HTTPS port to blank alone is not enough: NiFi still tried to load
`./conf/keystore.p12` (which is only generated on an HTTPS start) and failed with "Failed to load Key Store". So the
keystore and truststore properties are blanked too.

Change in `docker/compose.yml`, service `nifi`:

```diff
-    image: apache/nifi:1.22.0
+    image: apache/nifi:2.12.0
 ...
         { echo; echo '# BEGIN otel'; cat /opt/nifi/otel/bootstrap-otel.conf; echo '# END otel'; } >> conf/bootstrap.conf
-        exec ../scripts/start.sh
+        # Run a copy of the image's start script that, right before NiFi launches, switches to plain HTTP on 8080
+        # without authentication (NiFi 1.x style).
+        sed 's|^"$${NIFI_HOME}/bin/nifi.sh" run &|prop_replace nifi.web.https.port ""; prop_replace nifi.web.https.host ""; prop_replace nifi.web.http.port 8080; prop_replace nifi.web.http.host 0.0.0.0; prop_replace nifi.remote.input.secure false; prop_replace nifi.security.user.authorizer ""; prop_replace nifi.security.user.login.identity.provider ""; for k in keystore keystoreType keystorePasswd keyPasswd truststore truststoreType truststorePasswd; do prop_replace nifi.security.$$k ""; done\n&|' ../scripts/start.sh > /tmp/start-http.sh
+        exec sh /tmp/start-http.sh
```

Notes: `$$` is Compose's escape for `$`. With these changes `http://localhost:8080/nifi-api/flow/about` answers with
version 2.12.0, `scripts/nifi-flows` works unchanged, and the REST calls used by the tests work. The `start.sh` patch
depends on the line `"${NIFI_HOME}/bin/nifi.sh" run &` in the image's script; re-check it when the version changes.
