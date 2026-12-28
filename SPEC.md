# SPEC

Tracking work and notes for modernizing this fork of otel-nifi-extension.

## Fixed constraints (do not change)

- Java 25, Gradle 9.9.4.
- OpenTelemetry Java Agent and SDK dependencies are at the latest versions.

## Supported NiFi versions

| Extension version | NiFi version | Notes |
|---|---|---|
| `1.4.1` | 1.22.0 | The last version that supports NiFi 1.x. |
| `2.0.X` | 2.12.0 | Supported for the duration of the 2.0.X releases. |
| `2.1.X` (future) | a later NiFi 2.X | Started when we need to support a later NiFi 2.X version. |

- **2.0.X stays on NiFi 2.12.0.** `versions.nifi` in `build.gradle` and the image in `docker/compose.yml` do not change in
  a 2.0.X release.
- **A later NiFi 2.X version means a new minor version** (2.1.X, then 2.2.X, ...): change `versions.nifi`, the compose
  image, the tables here and in `README.md`, and check the Jackson override (see "Latest scan result").
- **The package is `...instrumentation.nifi.v2`, not `v2_12_0`:** the NiFi API should have no breaking changes within 2.X, so
  the package names only the major version and stays the same when `versions.nifi` changes.
- **One NiFi API version at a time.** If a NiFi 2.X version does make a breaking change, the code moves to the new API in a
  new minor version. There will be no second package or build that supports two API versions side by side.
- Muzzle checks `[versions.nifi,)`, so it also covers NiFi releases newer than the supported one. That is an early warning
  for breaking changes, not a promise of support.

## Done

- Replaced `io.opentelemetry.javaagent.bootstrap.internal.AgentInstrumentationConfig` (gone from the
  agent) in `ProcessSessionSingletons` with
  `DeclarativeConfigUtil.getInstrumentationConfig(GlobalOpenTelemetry.get(), "nifi")` and
  `getScalarList(...)`. See "Configuration options" below.

## First goal (done, 1.4.1): prove the library works as is

Before upgrading to Apache NiFi 2.12.0, show that the extension, as documented in `README.md`, creates OpenTelemetry
spans for NiFi processors on the NiFi version it targeted then (1.22.0). Released as 1.4.1.

## Test stack (`docker/`)

`docker/compose.yml` runs six services. Versions are pinned (no `latest`):

| Service | Image | Role |
|---|---|---|
| `nifi` | `apache/nifi:2.12.0` (Java 21; `1.22.0`, Java 11, in 1.4.1) | Runs with the agent and this extension. HTTP on 8080, no authentication (the 2.x image is patched to serve HTTP, see the compose file). |
| `minio` | `pgsty/silo:RELEASE.2026-09-16T00-00-00Z` | S3-compatible object store for ListS3/FetchS3Object. Credentials `test-access-key`/`test-secret-key`, data in tmpfs. NiFi reaches it at `http://minio:9000`; host port 9000 (`S3_PORT`). |
| `kafka` | `apache/kafka:4.4.0` | One KRaft node, no ZooKeeper, for ConsumeKafka/PublishKafka. NiFi reaches it at `kafka:9092`; the host at `localhost:9094` (`KAFKA_PORT`), which the broker advertises on its EXTERNAL listener, so the container and host port are the same number. NiFi 2.12.0 bundles `kafka-clients` 4.3.1. |
| `alloy` | `grafana/alloy:v1.23.0` | OTLP receiver (4317 gRPC, 4318 HTTP), forwards traces to Tempo. `docker/alloy/config.alloy` |
| `tempo` | `grafana/tempo:2.10.11` | Trace storage, single binary, data in tmpfs. `docker/tempo/tempo.yaml` |
| `grafana` | `grafana/grafana:13.4.0` | Explore traces. Anonymous admin, Tempo datasource provisioned. |

- `minio/minio` (Docker Hub, removed Sept 2026) and `quay.io/minio/minio` (anonymous pulls refused since 24 Sept 2026)
  can no longer be pulled, so the `minio` service uses `pgsty/silo`, a community fork of MinIO with the same S3 API and
  per-version tags. Alternative: `cgr.dev/chainguard/minio` (only `latest`; pin by digest; runs as user 65532).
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
| `processorInExternalPropagationListUsesTheAmbientContext` | `external-propagation-processors=ListFile`: the ListFile and Log spans descend from the `PUT .../run-status` REST call that ran ListFile. Control: GenerateFlowFile, started the same way but not in the list, is a root span in a trace without the REST call. |
| `customProcessorMovesTheFlowFileIntoTheProducersTraceFromS3Metadata` | 3 objects stored with `traceparent`/`tracestate` metadata. ListS3 -> `ContinueTraceFromAttributes` (named with `NoOTEL`) -> FetchS3Object -> LogAttribute: the processor's span is in the producer's trace (parent = metadata span id, tracestate kept) and links to the ListS3 span; FetchS3Object and LogAttribute are spans of the producer's trace; the NiFi trace holds only ListS3. |
| `extensionOptionsAreReadFromConfiguration` | The extension logs the three option values it read; they are the non-default ones from `bootstrap-otel.conf`. |
| `listenHttpContinuesTheCallersTrace` | `external-propagation-thread-prefixes=Listen`: a POST with a `traceparent` header to ListenHTTP gives a span named `Listen` (the prefix) in the caller's trace, followed by the next processor's span. |
| `splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested` | `use-links-processors=SplitText`: each of the 3 splits is a root span in its own trace with a link to the original trace. |
| `kafkaConsumeContinuesTheTraceOfTheProducerFromTheRecordHeaders` | A record with `traceparent`/`tracestate` headers: the ConsumeKafka span is a child of the producer's span in the producer's trace (tracestate kept), no links; LogAttribute continues it. |
| `kafkaConsumeOfRecordsFromSeveralTracesIntoOneFlowFileLinksToEachOfThem` | Three records from three traces in one poll, written to one flow file (DEMARCATOR with `Header Name Pattern` `app-.*`, see "Kafka"): the ConsumeKafka span has no parent, is in none of the three traces, and links to each of the three producer contexts. |
| `kafkaConsumeOfARecordWithoutTraceContextStartsANewTrace` | Control: a record without headers gives a root ConsumeKafka span, no links. Passes without the Kafka instrumentation; shows the Kafka flow works. |
| `kafkaPublishPutsTheTraceContextOfTheFlowFileIntoTheRecordHeaders` | GenerateFlowFile -> PublishKafka -> LogAttribute: the published record's `traceparent` header has the flow's trace id, and the producer span (from the header) is a descendant of the Generate span. Passes with and without the Kafka instrumentation. |
| `kafkaPublishFromAProcessorWithoutASpanStillPutsTheTraceContextOfTheFlowFileIntoTheRecordHeaders` | Same, PublishKafka named with `NoOTEL` (no span of its own): the record must still carry the flow's trace id and the producer span must be a child of the Generate span. |

### Kafka

Test setup: a `kafka` service in `docker/compose.yml`, a `KafkaBroker` test client, the flows `kafka-consume`,
`kafka-consume-batch`, `kafka-publish` and `kafka-publish-no-otel` in `Flows.java` (also usable with
`scripts/nifi-flows`; `send` on a consume flow publishes records with a new `traceparent` each; the host broker address
is `KAFKA_BOOTSTRAP`, default `localhost:9094`). NiFi 2.x components used: `Kafka3ConnectionService` (`bootstrap.servers`,
`security.protocol`), `ConsumeKafka` (`Processing Strategy` FLOW_FILE or DEMARCATOR, `auto.offset.reset=earliest`),
`PublishKafka` (`Transactions Enabled=false`). Run only these with
`./gradlew integrationTest --tests '*NiFiTracingIT.kafka*'` (~2 min).

What the instrumentation does (ported from the 1.x `ConsumerLease`/`PublisherLease` advice, which never matched on 2.x):

1. Consume (`NiFiKafkaMessageConverterInstrumentation`, `ConsumeKafkaSingletons`): every `KafkaMessageConverter.toFlowFiles`
   (FLOW_FILE and DEMARCATOR use `FlowFileStreamKafkaMessageConverter`) gets its record iterator wrapped. When the converter
   takes a record, the contexts in the record's headers (`ByteRecord.getHeaders()`, NiFi's own `RecordHeader`) are added to
   `ExternalContextTracker`; the converter then calls `session.create()`, which starts the flow file span, and that
   span takes the contexts: one distinct context becomes the parent, several become links, none gives the usual new trace.
2. Consume, DEMARCATOR (`NiFiByteRecordBundlerInstrumentation`): `ByteRecordBundler` merges records into one `ByteRecord`
   that keeps only the headers of the first. The contexts of every merged record are collected on the bundle
   (`update`/`create`) and moved to the merged record (`toByteRecord`).
3. Publish (`NiFiPublishKafkaInstrumentation`): `PublishKafka.publishFlowFile` runs with the context of the flow file's
   attributes current, so the agent's Kafka producer writes it into the record headers. The scope is closed when the
   method ends. This replaces `PublisherLeaseSingletons`, which never closed its scope (the old TODO about it is gone
   with that class).

Result: all 5 Kafka tests pass on NiFi 2.12.0 (14 of 14 integration tests, `build`, muzzle). Before the port: 2 of 5
(the control and the publish test), see below. Things I got wrong or found on the way:

- **The agent's class loader cannot see NAR classes.** A matcher such as `takesArgument(1, ByteRecord.class)` runs in the
  agent's class loader and threw `NoClassDefFoundError`, so the whole module failed to install (`Unable to load
  instrumentation nifi-kafka`, visible only with `-Dotel.javaagent.debug=true -Dotel.javaagent.logging=simple`: NiFi's
  logback hides the agent's debug lines otherwise). Matchers use `named("...")`; only advice bodies (inlined into the
  instrumented class) and helper classes may use NAR types. Muzzle does not catch this.
- **The session in `onTrigger` is a wrapper in NiFi 2.x** (`WeakHashMapProcessSessionFactory$FactoryRetainingProcessSession`),
  not the `StandardProcessSession` that the flow file span code runs on, so contexts stored per session were never found.
  `ExternalContextTracker` is now keyed by thread (cleared when `toFlowFiles` returns) and has no session argument.
- **DEMARCATOR does not merge records of different traces by default.** `BundleKey.equals` compares the topic partition,
  the *filtered* headers and the key, and with no `Header Name Pattern` the "filtered" headers are all headers, `traceparent`
  included. So by default each record of a different trace is its own flow file with a single parent. Records of
  several traces only share a flow file when a `Header Name Pattern` excludes the trace headers; the batch flow sets
  `app-.*`. My first version of that test had no pattern and the failure was blamed on the missing instrumentation
  before I had checked that the records merged at all.
- **Publish already worked without the port, except for a processor without a span.** The generic process session
  instrumentation keeps the PublishKafka span current, so the producer span is a child of it. My first test demanded
  the producer span be a child of the Generate span (what the 1.x advice gives); that pinned a 1.x detail, so the
  test now checks "same trace, descendant of the Generate span". The advice matters for a PublishKafka named with
  `NoOTEL`, which has no span of its own (test `...WithoutASpan...`, failed before the port, passes now).
- The agent's own Kafka consumer instrumentation also creates a `CONSUMER` span (`<topic> process`) in the producer's
  trace per record; the ConsumeKafka flow file span is a sibling of it, not part of it.
- The broker logs `Group coordinator ... is unavailable` at consumer start: normal while the group coordinator loads.
- The links test assumes one poll returns all three records (they are in the topic before the consumer starts; one
  partition). If a poll returned fewer, it would see fewer links.
- **Kafka client dependency:** `compileOnly kafka-clients:2.6.3` is gone. NiFi 2.12.0's processors NAR (`nifi-kafka-nar`) bundles
  no Kafka client; `kafka-clients` 4.3.1 is bundled only in `nifi-kafka-3-service-nar`, which the instrumentation does
  not touch. The port uses NiFi's own types (`ByteRecord`, `RecordHeader`, `BundleKey`/`BundleValue`), so the build
  has `compileOnly nifi-kafka-processors` and `nifi-kafka-service-api` at `versions.nifi` instead, and muzzle gets
  both as extra dependencies. Nothing in the code compiles against a Kafka client class, so there is no version to keep in
  step with NiFi's.
- Not covered: Processing Strategy RECORD. Its converters create the flow file before they read its records, so the
  records' contexts arrive after the span is started and are dropped (cleared when `toFlowFiles` returns). No test.

## Unit tests (`src/test`)

Run with `./gradlew test` (part of `build`). They run extension classes outside the agent, with the OpenTelemetry SDK
and `VirtualField`'s fallback implementation, so they need no Docker.

| Test | What it checks |
|---|---|
| `ProcessSpanTrackerTest.closingASessionWithSeveralFlowFilesLeavesNoContextOnTheThread` | A session with 10 flow file spans (each made current, like ListS3 listing 10 objects): after `close`, `Context.current()` is the root context and all spans have ended. |
| `ProcessSpanTrackerTest.spansMigratedToAnotherSessionAreClosedInReverseOrderToo` | The same after `migrate` moved the flow files to another session. |
| `ProcessSpanTrackerTest.closingASessionDoesNotTouchTheSpansOfAnotherSession` | `close` leaves the spans of other sessions alone. |

The first two failed before the fix (the thread kept one of the flow file spans as its current context). The flow file ids
are fixed, so the `ConcurrentHashMap` order, and with it the failure, is the same on every run. A tracer provider without a
span processor hands out no-op tracers (spans never record), so the test gives it a do-nothing processor.

## Bytecode version

The build runs on Java 25, but the JAR has to load in NiFi's JVM, so `compileJava` sets an older `options.release`:

- 2.0.X: release 21. NiFi 2.12.0 runs Java 21, not 25.
- 1.4.1: release 8. NiFi 1.22.0 runs on Java 11 (checked in the image: Temurin 11.0.19), and Java 8 is NiFi 1.x's minimum.

## 2.0.0: moving to NiFi 2.12.0 (pull request #2, branch `nifi-2-12`)

Changes:

- Packages renamed `...instrumentation.nifi.v1_22_0` -> `v2` (main and test; `git mv`, so history follows; the reason for
  `v2` is in "Supported NiFi versions"). The instrumentation module names (`nifi`, `nifi-kafka`) carry no version and are
  unchanged.
- `build.gradle`: one constant, `versions.nifi = "2.12.0"`, used by every NiFi dependency (also the test NAR and the
  muzzle block). `docker/compose.yml` still names the image by hand: change both together.
- `build.gradle`: `nifi-api`, `nifi-framework-core-api`, `nifi-repository-models` and the test NAR's `nifi-api` from
  1.22.0 to 2.12.0. `compileJava` and `compileItProcessorJava` use `release 21`: `apache/nifi:2.12.0` runs
  BellSoft JDK 21.0.12 (class version 65).
- `build.gradle`: new `implementation("org.apache.nifi:nifi-framework-api:2.12.0")`. `Connectable` extends
  `Triggerable` and `ComponentAuthorizable`, which live there. In 1.22 it came in transitively. The 2.12.0
  `nifi-framework-core-api` POM lists it without a version (managed nowhere in the parent chain), so Gradle drops it
  and `compileJava` failed with "cannot access Triggerable / ComponentAuthorizable". Source code is unchanged.
- `docker/compose.yml`: image `apache/nifi:2.12.0` plus the HTTP changes recorded below ("Changes needed to run NiFi
  2.12.0 over plain HTTP"). Also new: the test NAR is mounted into `nar_extensions/`, not `extensions/`. In the 2.x
  image the autoload directory is `./nar_extensions` (log: "Found 0 initial NARs from directory nar_extensions");
  `./extensions` holds the stock NARs. With the 1.x path, NiFi answered 409 "ContinueTraceFromAttributes is not known".

Results (all in one run after the last edit: `./gradlew build integrationTest muzzle`):

- [x] `./gradlew build` passes (compile, spotless, 3 unit tests).
- [x] **All 9 integration tests (the suite before the Kafka tests below) pass against NiFi 2.12.0.** This includes the S3 test: the trace context stored in
  object metadata is continued by `ContinueTraceFromAttributes` on 2.12.0 as on 1.22.0.
- [x] `./gradlew muzzle` passes for `nifi-framework-core-api` 2.12.0 and 2.13.0 (see the muzzle item below).
- [x] `scripts/nifi-flows provision s3`, `send s3 -n 2`, `delete s3` work on 2.12.0 (the delete disables the
  credentials service first; checked by hand: service `ENABLED` before, group gone after).

Test failures found on the first run, and their causes (all were test setup, not the extension):

- [x] `splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested`: the 2.x property is `Custom Text`, not
  `generate-ff-custom-text` (REST accepts only current names; 2.x properties have name = display name). Fixed in
  `Flows.java`; the test passes, which also confirms the trial's guess.
- [x] `customProcessorMovesTheFlowFileIntoTheProducersTraceFromS3Metadata`: three causes, in this order. (1) The test
  NAR was mounted in `extensions/`; the 2.x autoload directory is `nar_extensions/` (fixed in compose). (2) 2.x
  `ListS3`/`FetchS3Object` take credentials from an `AWS Credentials Provider Service` controller service, not
  `Access Key`/`Secret Key` (the test flow now creates an `AWSCredentialsProviderControllerService` with
  `Access Key ID`/`Secret Access Key`; `NiFiClient` got `createControllerService`, and `deleteGroup` disables
  the group's services first). (3) `write-s3-user-metadata` is now `Write User Metadata`, and MinIO needs
  `Use Path Style Access`=true (the endpoint is `http://minio:9000`, not `<bucket>.minio`).
- [x] `processorInExternalPropagationListUsesTheAmbientContext` failed after fix (1): the `external` flow listed
  `/opt/nifi/nifi-current/extensions`, which only contained the test NAR on 1.x, so ListFile found nothing and made
  no span. It now lists `/opt/nifi/otel` with `File Filter` `bootstrap-otel\.conf` (one file that compose always mounts).
- [x] muzzle: it checked `nifi-api` alone, but the instrumented classes live in other modules (`Connectable`,
  `ProcessGroup`: `nifi-framework-core-api`; `Triggerable`: `nifi-framework-api`; `StandardProvenanceReporter`,
  `StandardProcessSession`: `nifi-framework-core`). It now checks `nifi-framework-core-api` from `versions.nifi`
  upwards (`[2.12.0,)`, which today means 2.12.0 and 2.13.0) with the two other modules as extra dependencies.
  The old `(,)` range covered 0.x and 1.x, which this code does not support. The check is not part of `build` and not
  in CI: run `./gradlew muzzle`. New NiFi releases are picked up by the range. (With the old config, unchanged
  `develop` fails muzzle with `InvocationTargetException` and no message; not investigated.)
- [x] **The Kafka instrumentation is ported to NiFi 2.x** (see "Kafka"). It used to do nothing on 2.x; the notes below are
  the finding that led to the port. `NiFiKafkaInstrumentationModule` and
  `NiFiConsumerLease/PublisherLeaseInstrumentation` target `org.apache.nifi.processors.kafka.pubsub.ConsumerLease`
  and `PublisherLease`. NiFi 2.12.0 has no such classes (checked in the image: the Kafka processors are
  `org.apache.nifi.kafka.processors.ConsumeKafka`/`PublishKafka` in `nifi-kafka-nar`, on a separate Kafka service).
  So there were no spans or context propagation for Kafka on 2.12.0. The module was excluded from muzzle in
  `build.gradle` until the port; the exclusion is removed.
- [x] Source change needed to compile: none. Dependency change needed: `nifi-framework-api` (see above).
- [ ] Not tried on 2.12.0: any processor type outside the simple test flows (as on 1.22.0).

## Status

- [x] Stack comes up and `./gradlew integrationTest` passes (14 tests including 5 Kafka tests, ~5 min; 1.4.1 has
  9 tests, ~2.5 min). `build` and CI do not run it.
- [x] The three config options are read from configuration (log line test). Behavior is tested for
  `external-propagation-thread-prefixes` and `use-links-processors`.
- [x] `external-propagation-processors` is tested (see "external-propagation-processors" below).
- [ ] Not covered yet: processors that use `session.get(int)`/`get(FlowFileFilter)`, merge/split, clone,
  error status from `ComponentLog.error`.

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
- `README.md` listed the default of `external-propagation-thread-prefixes` as `ListenHTTP,Consume AMPQ` (probably a typo
  for AMQP). The code has always defaulted to `ListenHTTP` only, so the README was changed to match the code. All three
  defaults in the README table now equal the code's. No test covers the defaults: `extensionOptionsAreReadFromConfiguration`
  only checks the non-default values set in `docker/nifi/bootstrap-otel.conf`.
- Why not `SystemProperty.getList`: it only sees system properties and env vars, not the agent's
  `otel.javaagent.configuration-file` or declarative config files.

## Bug found and fixed: links never worked

With `use-links-processors` set, the span for a cloned/created flow file was lost ("No active span for flow file
found") because `SpanLinkTracker` used `VirtualField<Span, Set<SpanContext>>`. `Span` is an OpenTelemetry API type
the agent itself uses, so the agent cannot add a field to it: `VirtualField not found` at runtime
(`ExceptionInInitializerError` / `NoClassDefFoundError`), hidden by `suppress = Throwable.class` in the advice.
It also affected `ProvenanceReporter.join`. `SpanLinkTracker` now keeps the de-duplication set in a synchronized
`WeakHashMap<Span, Set<SpanContext>>`. Found by `splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested`.

## Bug found and fixed: a stale context stayed on the NiFi thread

`ProcessSpanTracker.close()` closed the flow file scopes in `ConcurrentHashMap` order, not in the reverse order they were
opened. Closing a scope puts back the context that was current before it was opened, so closing them out of order leaves
the thread with the context of one of the flow file spans. This happens when a session handles 2 or more flow files
(ListS3 listing 3 objects). Whatever that thread does next inherits that trace: after an `s3` flow run, a ListenHTTP that
was started later recorded its `Listen` span in a ListS3 trace instead of the trace of the caller's `traceparent`
header (live repro: POST with trace id `6999...`, `Listen` span in trace `a59e...`). Found because
`listenHttpContinuesTheCallersTrace` failed in 2 of 3 full `integrationTest` runs (it passed alone).

Fix: `ProcessSpanTracker.set` wraps each scope in an `OrderedScope` with a number from a global counter, and `close`
closes the scopes in descending order, then ends the spans. The number stays with the scope when `migrate` moves it to
another session.

Checked: the unit tests above (failed before, pass after); 2 full `integrationTest` runs, 9 of 9 each; the live repro
(run the `s3` flow, then start ListenHTTP 6 times): all 6 `Listen` spans were in the trace that was sent (before the fix,
one of 3 was not).

## Exploring with the long-running stack: `scripts/nifi-flows`

Flows are defined once in `Flows.java` and used by both the tests and the CLI (`FlowsCli.java`).

```bash
./gradlew stageDockerAssets && docker compose -f docker/compose.yml up -d
scripts/nifi-flows provision all     # chain, no-otel, split, listen-http, external, s3
scripts/nifi-flows send s3 -n 3      # store 3 objects (with traceparent user metadata) in the object store, list them once
scripts/nifi-flows send chain -n 5   # run GenerateFlowFile 5 times (on demand, never scheduled)
scripts/nifi-flows send listen-http  # POST with a new traceparent; prints the trace id
scripts/nifi-flows list | stop | start | delete <flow|all>
```

- Defaults match `docker/compose.yml`; override with `NIFI_URL`, `LISTEN_HTTP_URL`, `S3_URL`, `GRAFANA_URL`.
- NiFi's `conf/` is a volume, so flows survive `docker compose restart`/`up --force-recreate`. Use `down -v` to reset.
  The entrypoint replaces its `# BEGIN otel`/`# END otel` block in `bootstrap.conf` on every start.
- Tempo makes new traces searchable after roughly 10-30 s.

## Repository

- The repo uses the SHA-256 object format (`git rev-parse --show-object-format` prints `sha256`). The history was converted
  from SHA-1 with `git fast-export | git fast-import`, because `origin`
  (`git@github.com:bookworm-jimm/otel-nifi-extension.git`) was created as a SHA-256 repository and git cannot push SHA-1
  history into one. All commit ids changed (`develop` `dbace8a` -> `0e763d7`, `main` `8310105` -> `befbe04`). File
  contents, authors, dates and subjects are identical. The 9 signed upstream commits lost their signatures.
- Remotes: `origin` (bookworm-jimm, SHA-256, the one to use) and `old-origin` (danielshiplett, SHA-1, history before the
  conversion).
- **This is a hard fork; upstream is not tracked any more.** The upstream project is
  `git@github.com:galbash/otel-nifi-extension.git` (last upstream commit taken over: `8310105` "Add NoOTEL tag (#11)",
  now `befbe04` here). It appears to be no longer developed, and nothing will be contributed back. The `source` remote and
  its remote-tracking branches were removed (it is SHA-1 and could not be fetched into this SHA-256 repo anyway).
- Backups of the SHA-1 repository, outside the workspace in `~/workspace`: `otel-nifi-extension.sha1-backup.git` (mirror
  clone) and `otel-nifi-extension.sha1-dotgit` (the original `.git` directory). Delete them when no longer needed.

## CI (GitHub Actions, `.github/workflows`)

Three things, kept basic:

| Workflow | Starts on | Does |
|---|---|---|
| `build.yml` | called by the other two | Job `build`: JDK 25 (Temurin), `./gradlew build`, uploads `build/libs/otel-nifi-extension-*-all.jar` as artifact `extension-jar`. Job `scan`: Trivy on that JAR, prints the table in the job log, uploads artifact `trivy-report` (`trivy-report.txt`, `trivy-report.json`) and writes the table to the job summary. |
| `ci.yml` | push to `main` or `develop`, pull requests, manual | calls `build.yml` |
| `release.yml` | **manual only** ("Run workflow", never automatically) | calls `build.yml`, then `gh release create` with the JAR, `trivy-report.txt` and `trivy-report.json`. Inputs: `tag` (must be `v` + the version in `build.gradle`, checked against the JAR name) and `draft` (default true). The tag is created on the commit the workflow runs on. |

- **Releases:** `v1.4.1` (2026-12-28) is the first one. Nothing runs `release.yml` except a person starting it.
- **Trivy findings are reported, never fail the build** (`--exit-code 0`). To gate on them later: change it to
  `--exit-code 1` in `build.yml` (decide what to do with unfixable findings first).
- **Use `trivy rootfs`, not `trivy fs`.** Checked with Trivy v0.77.0 on the real JAR: `trivy fs` (file or directory)
  skips JARs, prints `Supported files for scanner(s) not found` and a clean-looking empty report. `trivy rootfs` finds the
  bundled Java packages (40 in 1.4.1 with NiFi 1.22.0, 28 with NiFi 2.12.0). The scan step fails if the JSON has no
  `lang-pkgs` result, so an empty scan cannot pass as clean.
- **Pinned to full commit SHAs** (version in a comment): `actions/checkout` v7.0.1, `actions/setup-java` v6.3.0,
  `gradle/actions/setup-gradle` v6.5.0, `actions/upload-artifact` v7.0.2, `actions/download-artifact` v8.0.2. Trivy runs
  from `ghcr.io/aquasecurity/trivy:0.77.0` pinned by digest. The Trivy GitHub Action is not used: its tags were hijacked in
  March 2026 ([GHSA-69fq-xp46-6x23](https://github.com/aquasecurity/trivy/security/advisories/GHSA-69fq-xp46-6x23)).
  Pins do not update themselves; check them now and then (Dependabot can update the action pins).
- **SHA-256 repository:** `actions/checkout` needs >= 6.0.3 (fix for SHA-256 repositories, PR #2439); v7.0.1 includes it.
  GitHub reports this repo's `hash-algorithm` as `sha256`. GitHub's SHA-256 support is a preview (announced 2026-12-03).
- `setup-gradle` uses `cache-provider: basic` (plain `actions/cache`, free for every repository); its default "enhanced"
  caching is free for public repositories only. It also validates the Gradle wrapper JAR.
- **Free plan (checked in GitHub's billing docs):** public repo: standard runners are free. If the repo were private: the
  plan includes $12/month of compute (about 2,000 Linux minutes), 500 MB artifact storage (shared with Packages) and
  10 GB cache per repository. Releases are free. Not used here because they need a paid plan for private repos: code
  scanning (SARIF upload) and artifact attestations.
- Tested locally (not on GitHub): `actionlint` is clean; the `scan` step script was run against the real JAR with the
  pinned Trivy image (on `develop`: 0 CRITICAL, 7 HIGH; on `nifi-2-12`: 4 HIGH before the Jackson override, 0 after it;
  the table is printed to the console; the report files and summary were produced); the guard fails on `trivy fs`
  output; the `release` script was run with a stub `gh` (right tag -> expected `gh release create` arguments, wrong tag ->
  error).
- **First run on GitHub** (on `develop` with NiFi 1.22.0; push of `3d8f668`, run 50152154430): `build` and `scan` passed. `actions/checkout`,
  `setup-java`, `setup-gradle`, `upload-artifact`/`download-artifact` and the Trivy container all work on this SHA-256
  repository. The artifacts were downloaded with `gh run download` and checked: `extension-jar` is byte-identical to a local
  `./gradlew build` of the same commit; `trivy-report` lists the 40 Java packages and the same 7 HIGH CVEs (text and JSON agree).
- **First release on GitHub** (`v1.4.1`, 2026-12-28, run 52313582305 on `main` at `04136c6`): all four jobs passed. The run made
  a draft with the JAR and both Trivy reports; their checksums match GitHub's. The draft has no tag: GitHub created
  `v1.4.1` (a lightweight tag on `04136c6`) when the draft was published. So releases work on this SHA-256 repository.
- **Release notes** are generated (Trivy summary and pull request list); `release.yml` does not read `CHANGELOG.md`. For
  1.4.1 the changelog section was added to the draft by hand (`gh release edit <tag> --notes-file <file>`) before
  publishing (`gh release edit <tag> --draft=false`).

**Latest scan result** (NiFi 2.12.0; JAR `otel-nifi-extension-2.0.0-all.jar`; Trivy 0.77.0; CI run 52314597968 of pull
request #2 on 2026-12-28): **0 CRITICAL, 0 HIGH**. In the local scan of 2026-12-18 Trivy saw `jackson-core` 2.22.3,
`jackson-databind` 2.22.3 and `jackson-annotations` 2.22 in the JAR.

**Jackson override (temporary).** Before it, the same scan found **0 CRITICAL, 4 HIGH**, all in the bundled Jackson 2.22.2:

| Package | CVE | Fixed in |
|---|---|---|
| `jackson-core` | CVE-2026-89407 | 2.18.11, 2.21.7, 2.22.3 |
| `jackson-core` | CVE-2026-89425 | 2.18.11, 2.21.7, 2.22.3 |
| `jackson-databind` | CVE-2026-91776 | 2.18.11, 2.21.7, 2.22.3 |
| `jackson-databind` | CVE-2026-91777 | 2.18.11, 2.21.7, 2.22.3 |

Where Jackson comes from: `nifi-framework-core-api` 2.12.0 -> `nifi-site-to-site-client` (`jackson-core`,
`jackson-databind`) and `nifi-expression-language` (`jackson-databind`), with the version set by `jackson-bom` 2.22.2.
The shadow JAR bundles it (about 1,170 Jackson classes). Nothing in `src/main` uses Jackson. `build.gradle` now has
`constraints` that raise `jackson-core` and `jackson-databind` to 2.22.3 (`versions.jacksonOverride`; Gradle shows the
reason with `dependencyInsight --dependency jackson-core --configuration runtimeClasspath`). A constraint can only raise a
version, never lower it. **Revisit the override when `versions.nifi` is updated:** if the new NiFi brings in Jackson
>= 2.22.3, remove the constraints and `jacksonOverride`; if it brings in an older one, scan first and keep or adjust
the override. `jackson-annotations` is not overridden (not reported; 2.22 is its version for 2.22.x).

History: release 1.4.1 (NiFi 1.22.0) has 0 CRITICAL and 7 HIGH in Jackson 2.15.2 (2 in `jackson-core`, 5 in
`jackson-databind`) and 40 Java packages. The move to NiFi 2.12.0 changed the Jackson version and the findings.
The count depends on Trivy's vulnerability database on the day, so it can change without a code change: the job log, the
job summary and the `trivy-report` artifact of the latest run are the current truth.

## Branch rules (GitHub rulesets)

Defined in `.github/rulesets/*.json` and applied with the REST API (the files are the source of truth; GitHub does not
read them by itself). Create: `gh api repos/bookworm-jimm/otel-nifi-extension/rulesets --method POST --input
.github/rulesets/main.json`. Change an existing one: `... /rulesets/<id> --method PUT --input <file>` (ids: `gh api
repos/bookworm-jimm/otel-nifi-extension/rulesets`). Rulesets are free for public repositories, also in a Free organization.

| Branch | Rules | Who is exempt |
|---|---|---|
| `main` | Changes only through a pull request. The pull request must come from `develop` of this repository (required check `pr-source-is-develop`, reported by GitHub Actions only). Merge commits only. No force push, no delete. | nobody |
| `develop` | Changes only through a pull request. No force push, no delete. Any member with write access can merge a pull request into it. | organization owners (always); today that is only `danielshiplett` |
| any other branch | no rules | - |

- **Only develop can merge into main.** Rulesets cannot restrict the source branch of a pull request, so
  `.github/workflows/pr-source-check.yml` does: it fails unless the head is `develop` in this repository (a fork's branch
  named `develop` fails too). It uses `pull_request`, not `pull_request_target`, because GitHub blocks that event by
  default in public repositories since 2026-12-02. Limitation: with `pull_request` the workflow file comes from the pull
  request, so a pull request that edits `pr-source-is-develop` can change its own check. This stops mistakes, not a person
  who wants to get around it. Hardening if needed: require a review from a code owner of `.github/` on `main`, or allow
  `pull_request_target` for this one workflow with an Actions event policy.
- **"Except me".** A ruleset's bypass list takes roles, organization owners, teams and apps, not individual users. The
  bypass is "organization owners", and `danielshiplett` is the only owner of `bookworm-jimm`. If another owner is added,
  they can push to `develop` too. A team with only you in it would be the exact fix.
- **Branches of other members.** They need the write role. The rules cannot stop a member from pushing to another member's
  branch; any branch except `main` and `develop` is open to everyone with write access.
- **Merge commits only on `main`.** Squash or rebase merges of `develop` into `main` would give `main` commits that
  `develop` does not have, and the next pull request would show the old commits again. Relax it in `main.json` if you
  prefer.
- **Not set** (not requested): required approvals (0 now), required CI checks (`build-and-scan / ...`), code owners.
- **Tested** with a temporary ruleset on a scratch branch with exactly the rules of `main` and no bypass, then removed: a
  direct push was rejected (`Changes must be made through a pull request`, `Required status check "pr-source-is-develop" is
  expected`), as were a force push and a branch delete, for an organization owner. (A first try only created a new
  branch, which the rules do not block: they govern existing branches.) `danielshiplett`'s direct push to `develop` works
  through the bypass. The check script was run locally for: develop, another branch, a fork's `develop`.

## Releases only from main

`release.yml` starts with a `check-branch` job that fails unless the run is on `refs/heads/main`; the build and the release
need it, so a run from another branch or a tag stops before anything is built or created. Chosen in the "Use workflow
from" box when starting the run. The script was tested locally for `main`, `develop` and a tag. On GitHub it let the
1.4.1 release from `main` through; that it stops a run from another branch is not checked there yet (see TODO).
Limitation: a person with write access could start a copy of the workflow edited on their own branch.
The rules above do not prevent that. Hardening if needed: a `release` environment that only `main` may deploy to, with a
required reviewer, and the release job using it.

## Environment notes

- The host disk was 96% full during this work. NiFi's content repository logs "waiting for archive" when the disk is
  more than about half full; it recovered each time but runs were slow at times.

## TODO

- [ ] Kafka: Processing Strategy RECORD is not supported (the flow file span starts before the records are read) and not
  tested.
- [ ] Start `release.yml` from `develop` with a made-up tag (it must stop in `check-branch`; the tag would not match the
  JAR version either, so nothing can be created), to check the branch guard on GitHub.
- [x] Creating a tag and a release with `release.yml` works on this SHA-256 repository (first release, `v1.4.1`; see "CI").
  Pull requests work too.
- [ ] Dependabot and code scanning are not verified on a SHA-256 repository (GitHub's SHA-256 support is a preview).
- [ ] Jackson override (see "Latest scan result"): `build.gradle` forces `jackson-core` and `jackson-databind` to 2.22.3
  because the NiFi 2.12.0 dependencies bring in 2.22.2 with 4 HIGH vulnerabilities. Revisit it when the NiFi version is
  updated. Open question: the extension does not use Jackson itself, so the JAR may not need to bundle it at all (NiFi
  provides its own at run time); not tried. (Release 1.4.1, with NiFi 1.22.0: Jackson 2.15.2, 7 HIGH, not overridden.)

## Trial run against NiFi 2.12.0 (history; adopted in 2.0.0, see "2.0.0: moving to NiFi 2.12.0" for the current state)

Only `docker/compose.yml` was changed for the trial (image `apache/nifi:2.12.0`, Java 21.0.12, agent 2.34.0,
extension built as is). Result: the agent and the extension load with no errors, and 6 of 7 integration tests pass.

- [ ] **FAILED: `splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested`** (timeout after 3 minutes). SplitText
  produced one split (`fragment.count=1`) instead of three, and only one `LogAttribute` ran, so there were not three
  linked spans to find. Probable cause [INFERENCE, not checked]: the test flow (`Flows.java`, `split` flow) sets
  `GenerateFlowFile` with the property `generate-ff-custom-text`; NiFi 2.x probably renamed it (to `Custom Text`), so
  the property was ignored and the three input lines were never generated. A test-input problem, not an extension
  bug, until shown otherwise. Until fixed, `use-links-processors` is not shown to work on 2.12.0.
- [ ] `external-propagation-processors` was untested at the time of the trial. It is tested on 1.22.0 now (ListS3);
  not run on 2.12.0.
- [ ] Not tried on 2.12.0: any processor type outside the simple test flows.
- [ ] To adopt 2.12.0 later: `compileJava` to release 21 (2.12.0 runs Java 21; done on branch `nifi-2-12`), and fix
  the split test input above.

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

## external-propagation-processors

What it does (from `ProcessSessionSingletons.getDefaultContext`): for a processor in the list, the parent of a new flow
file span is the context that is current when the flow file is created or read; for all others it is the root context.
A `traceparent` attribute on the flow file still wins. The current context on a processor thread is whatever the agent
handed to it. Example: when a processor is run through `PUT /nifi-api/processors/{id}/run-status`, the REST call's
server span is current, and a processor in the list joins that trace.

- Test `processorInExternalPropagationListUsesTheAmbientContext`: `bootstrap-otel.conf` lists `ListFile` (flow
  `external`: ListFile -> LogAttribute, listing the one file in NiFi's `extensions` directory, which only has the test
  NAR). The listed flow file and its downstream span are in the trace of the REST call. Control: GenerateFlowFile (flow
  `chain`), started the same way but not listed, is a root span in a trace of its own. Not `GenerateFlowFile` as the
  listed processor, so that the `chain` traces you explore stay free of the REST call; not `ListS3`, because the S3
  design below needs ListS3 to start its own traces. The test failed when the option did not list the processor
  (checked earlier with ListS3 listed and the option set to `TestProcessorA`).
- Observation (not changed): the span scope of a flow file stays open until the session is committed. For a listed
  processor that creates several flow files in one run (ListS3 with several objects), span 2 becomes a child of span
  1, span 3 of span 2, and so on: a chain N deep instead of N siblings. Another reason not to list ListS3.

## S3 objects with trace context in their metadata

Design: the producer of the objects (not ours) stores W3C `traceparent` and `tracestate` as S3 user metadata
(`x-amz-meta-traceparent`, `x-amz-meta-tracestate`). In NiFi: ListS3 -> custom processor -> FetchS3Object -> ... ListS3
starts a trace of its own for each object. The custom processor starts a span in the producer's trace (parent = the span
from the metadata) with a link to the ListS3 span, and writes its own span's context to the flow file's `traceparent` and
`tracestate` attributes. FetchS3Object and everything after it are then spans of the producer's trace.

Validated with `ContinueTraceFromAttributes` (test NAR built from `src/itProcessor`, mounted into NiFi's NAR autoload
directory by `docker/compose.yml`; it stands in for the real processor and can serve as a reference). Test
`customProcessorMovesTheFlowFileIntoTheProducersTraceFromS3Metadata`, flow `s3` (`scripts/nifi-flows provision s3`,
`send s3 -n 3`). Per object, two traces:

- Producer's trace: `Process S3 Object` (the processor's span, kind CONSUMER, parent = span id from the metadata, trace
  state = the metadata's `tracestate`) -> `FetchS3Object:Fetch` (+ `S3.GetObject`) -> `LogAttribute:Log`.
- NiFi trace: `ListS3:List` (root, + `S3.ListObjects`, `S3.GetObjectMetadata`). `Process S3 Object` links to it. The NiFi
  trace has no link back and no other NiFi spans; the connection from that side is the span's attribute
  `nifi.attributes.s3.user.metadata.traceparent`.

How it works and what to know:

- **The processor must be named with `NoOTEL`.** At transfer the extension writes the context of its own span for the flow
  file to `traceparent` (`handleTransferFlowFile`), so a processor cannot move the flow file to another trace while the
  extension traces it. Checked: with the same flow and the processor not tagged, FetchS3Object and Log stay in the NiFi
  trace and the test fails. A `NoOTEL` processor has no extension span, so the `traceparent`/`tracestate` it writes stay on
  the flow file and the next processor's span uses them as parent. Cost: the extension logs `No active span for flow file
  found` (WARN) once per flow file the processor transfers, and the processor has no extension span of its own (its own
  span is the one in the producer's trace).
- Neither the agent nor this extension reads trace context from S3 object metadata. The agent's AWS SDK instrumentation
  creates client spans and injects context into HTTP headers; its messaging propagation for AWS is for SQS/SNS message
  attributes. The extension only extracts from the flow file attribute named `traceparent`. So a processor has to do it.
- ListS3 needs "Write User Metadata" = true; the metadata then arrives as flow file attributes
  `s3.user.metadata.traceparent` and `s3.user.metadata.tracestate` (S3 lower-cases metadata keys). Cost: one extra
  `S3.GetObjectMetadata` (HEAD) request per object.
- ListS3 (not in `external-propagation-processors`) starts one trace per object, not one trace per listing.
- The link target is the context in the plain `traceparent` attribute when the processor runs, which is the ListS3 span
  (the extension set it when ListS3 transferred the flow file).
- Objects whose metadata has no valid `traceparent`: the processor's span then has no parent from the metadata and is a
  new root trace (the extraction gives an empty context) [INFERENCE, not tested]; decide what the real processor should do.

Findings to know about (not changed):

- FetchS3Object (1.22.0) also copies the object's user metadata to flow file attributes without prefix: `traceparent` and
  `tracestate` are set to the producer's values (visible in the Fetch span's `nifi.attributes.traceparent`). The extension
  overwrites `traceparent` at transfer, but only writes `tracestate` when the span has one. In this flow the Fetch span
  is in the producer's trace, so the values it leaves are consistent with it.
- Superseded: the first version put the processor after FetchS3Object. Then the flow file stayed in the NiFi trace
  (ListS3 -> Fetch -> processor's extension span -> Log), and the processor's span in the producer's trace linked to the
  Fetch span.

How it was explored: `scripts/nifi-flows provision s3 && scripts/nifi-flows send s3 -n 3`, then Tempo
(`{ span.nifi.processgroup.name = "s3" }`).
