package io.opentelemetry.javaagent.instrumentation.nifi.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.opentelemetry.javaagent.instrumentation.nifi.it.Flows.Flow;
import io.opentelemetry.javaagent.instrumentation.nifi.it.TempoClient.Span;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Runs NiFi 2.12.0 with the OpenTelemetry Java agent and this extension, as described in README.md
 * (see docker/nifi/bootstrap-otel.conf for the extension options used here), runs the flows from
 * {@link Flows} and checks the resulting spans in Tempo.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class NiFiTracingIT {
  private OtelNifiStack stack;
  private NiFiClient nifi;
  private TempoClient tempo;

  @BeforeAll
  void startStack() {
    stack = new OtelNifiStack();
    stack.start();
    nifi = new NiFiClient(stack.nifiUri());
    tempo = new TempoClient(stack.tempoUri());
    await("Tempo ready").atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(2)).until(tempo::isReady);
    await("NiFi ready").atMost(Duration.ofMinutes(6)).pollInterval(Duration.ofSeconds(5)).until(nifi::isUp);
  }

  @AfterAll
  void stopStack() throws Exception {
    if (stack != null) {
      stack.dumpLogs();
      stack.close();
    }
  }

  @Test
  void javaAgentIsAttachedToNiFi() {
    assertThat(stack.logLines("nifi"))
        .anyMatch(line -> line.contains("opentelemetry-javaagent - version"));
  }

  @Test
  void grafanaHasWorkingTempoDatasource() throws Exception {
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(
                        stack.grafanaUri().resolve("/api/datasources/uid/tempo/health"))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body()).contains("\"status\":\"OK\"");
  }

  /** Generate -> UpdateAttribute -> LogAttribute must give one trace, one span per processor. */
  @Test
  void everyProcessorInAFlowGetsASpanInTheSameTrace() {
    String suffix = suffix();
    Flow flow = Flows.provision(nifi, "chain", suffix);
    List<Span> spans;
    try {
      Flows.send(nifi, flow, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      spans = awaitTrace("Generate" + suffix, spansFor("Generate" + suffix, "Update" + suffix, "Log" + suffix));
    } finally {
      Flows.stop(nifi, flow);
    }

    Span generated = byComponent(spans, "Generate" + suffix);
    Span updated = byComponent(spans, "Update" + suffix);
    Span logged = byComponent(spans, "Log" + suffix);

    assertThat(generated.name()).isEqualTo("GenerateFlowFile:Generate" + suffix);
    assertThat(updated.name()).isEqualTo("UpdateAttribute:Update" + suffix);
    assertThat(logged.name()).isEqualTo("LogAttribute:Log" + suffix);
    assertThat(List.of(generated, updated, logged)).allSatisfy(span -> {
      assertThat(span.serviceName()).isEqualTo("nifi");
      assertThat(span.attributes()).containsEntry("nifi.processgroup.name", flow.groupName());
    });
    assertThat(generated.attributes())
        .containsEntry("nifi.component.id", flow.entry().id())
        .containsEntry("nifi.component.type", "GenerateFlowFile")
        .containsEntry("nifi.relationship.target", "success");
    assertThat(updated.attributes()).containsEntry("nifi.attributes.test.attr", "hello");

    // The span context travels in the flow file attributes: each processor continues the trace.
    assertThat(generated.parentSpanId()).isEmpty();
    assertThat(updated.parentSpanId()).isEqualTo(generated.spanId());
    assertThat(logged.parentSpanId()).isEqualTo(updated.spanId());
  }

  /** README "Tags Options": a processor with NoOTEL in its name is not traced. */
  @Test
  void processorTaggedNoOtelGetsNoSpan() {
    String suffix = suffix();
    Flow flow = Flows.provision(nifi, "no-otel", suffix);
    List<Span> spans;
    try {
      Flows.send(nifi, flow, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      spans = awaitTrace("Generate" + suffix, spansFor("Generate" + suffix, "Log" + suffix));
    } finally {
      Flows.stop(nifi, flow);
    }

    String silent = "Silent-NoOTEL" + suffix;
    assertThat(spans)
        .extracting(span -> span.attributes().get("nifi.component.name"))
        .doesNotContain(silent);
    assertThat(tempo.search("{ span.nifi.component.name = \"" + silent + "\" }")).isEmpty();
  }

  /** The values from docker/nifi/bootstrap-otel.conf, not the built-in defaults, are in effect. */
  @Test
  void extensionOptionsAreReadFromConfiguration() {
    String suffix = suffix();
    Flow flow = Flows.provision(nifi, "chain", suffix);
    try {
      Flows.send(nifi, flow, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      // the extension logs its settings when the first flow file is handled
      await("extension config log line")
          .atMost(Duration.ofMinutes(1))
          .until(() -> stack.logLines("nifi").stream().anyMatch(l -> l.contains("NiFi instrumentation config")));
    } finally {
      Flows.stop(nifi, flow);
    }
    assertThat(stack.logLines("nifi"))
        .anyMatch(
            line ->
                line.contains(
                    "external-propagation-processors=[ListFile],"
                        + " use-links-processors=[SplitText],"
                        + " external-propagation-thread-prefixes=[Listen]"));
  }

  /**
   * external-propagation-thread-prefixes: ListenHTTP handles requests on its own threads, where the
   * span of the incoming HTTP request is current. With the prefix configured, the flow file span
   * continues the trace of the caller's traceparent header, and is named after the prefix.
   */
  @Test
  void listenHttpContinuesTheCallersTrace() {
    String suffix = suffix();
    Flow flow = Flows.provision(nifi, "listen-http", suffix);
    List<Span> spans;
    try {
      String traceId = Flows.send(nifi, flow, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka()).get(0);
      spans = awaitSpans(traceId, spansFor("Log" + suffix));
    } finally {
      Flows.stop(nifi, flow);
    }

    // named after the configured prefix ("Listen"), not the default ("ListenHTTP")
    Span listen = spans.stream().filter(span -> span.name().equals("Listen")).findFirst().orElseThrow();
    Span logged = byComponent(spans, "Log" + suffix);
    assertThat(listen.parentSpanId()).isNotEmpty();
    assertThat(logged.parentSpanId()).isEqualTo(listen.spanId());
  }

  /**
   * use-links-processors: SplitText creates its splits from the incoming flow file. Because it is
   * configured, each split starts a new trace that links back to the original span instead of
   * becoming its child.
   */
  @Test
  void splitsOfAProcessorInUseLinksProcessorsAreLinkedNotNested() {
    String suffix = suffix();
    Flow flow = Flows.provision(nifi, "split", suffix);
    try {
      Flows.send(nifi, flow, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      String generateComponent = "Generate" + suffix;
      String splitComponent = "Split" + suffix;
      AtomicReference<List<Span>> linked = new AtomicReference<>();
      await("linked split spans")
          .atMost(Duration.ofMinutes(3))
          .pollInterval(Duration.ofSeconds(3))
          .until(
              () -> {
                String originalTrace = null;
                for (String id : tempo.search("{ span.nifi.component.name = \"" + generateComponent + "\" }")) {
                  originalTrace = id;
                }
                if (originalTrace == null) {
                  return false;
                }
                List<Span> splitSpans = new java.util.ArrayList<>();
                for (String id : tempo.search("{ span.nifi.component.name = \"" + splitComponent + "\" }")) {
                  tempo.spans(id).stream()
                      .filter(span -> splitComponent.equals(span.attributes().get("nifi.component.name")))
                      .forEach(splitSpans::add);
                }
                String original = originalTrace;
                List<Span> withLink =
                    splitSpans.stream()
                        .filter(span -> span.links().stream().anyMatch(link -> link.traceId().equals(original)))
                        .toList();
                if (withLink.size() < 3) {
                  return false;
                }
                linked.set(withLink);
                return true;
              });

      // three lines, three splits, each in a trace of its own
      assertThat(linked.get()).hasSize(3);
      assertThat(linked.get()).allSatisfy(span -> assertThat(span.parentSpanId()).isEmpty());
      assertThat(linked.get().stream().map(Span::traceId).distinct()).hasSize(3);
    } finally {
      Flows.stop(nifi, flow);
    }
  }

  /**
   * external-propagation-processors: a processor in the list (ListFile) takes the context that is
   * current when it runs as the parent of its flow file span, where other processors start a new
   * trace. Here the ambient context is the NiFi REST call that triggers the run ({@code PUT
   * .../run-status}), which the agent hands to the processor thread. GenerateFlowFile, triggered the
   * same way but not in the list, is the control.
   */
  @Test
  void processorInExternalPropagationListUsesTheAmbientContext() {
    String suffix = suffix();
    Flow external = Flows.provision(nifi, "external", suffix);
    Flow chain = Flows.provision(nifi, "chain", suffix);
    List<Span> listed;
    List<Span> generated;
    try {
      Flows.send(nifi, external, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      Flows.send(nifi, chain, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      listed = awaitTrace("ListFile" + suffix, spansFor("ListFile" + suffix, "Log" + suffix));
      generated =
          awaitTrace("Generate" + suffix, spansFor("Generate" + suffix, "Update" + suffix, "Log" + suffix));
    } finally {
      Flows.stop(nifi, external);
      Flows.stop(nifi, chain);
    }

    // The listed flow file continues the REST call that ran ListFile.
    Span trigger =
        listed.stream()
            .filter(span -> span.name().startsWith("PUT /nifi-api/processors/"))
            .findFirst()
            .orElseThrow();
    assertThat(isDescendant(byComponent(listed, "ListFile" + suffix), trigger, listed)).isTrue();
    assertThat(isDescendant(byComponent(listed, "Log" + suffix), trigger, listed)).isTrue();

    // Control: GenerateFlowFile was started with run-status too, but is not in the list: a trace of its own.
    assertThat(byComponent(generated, "Generate" + suffix).parentSpanId()).isEmpty();
    assertThat(generated).noneMatch(span -> span.name().startsWith("PUT /nifi-api/"));
  }

  /**
   * The S3 use case: the producer of the objects stores its {@code traceparent} and {@code
   * tracestate} as object metadata. ListS3 starts a trace of its own for each object. The custom
   * processor ({@code ContinueTraceFromAttributes}, named with NoOTEL) starts a span in the
   * producer's trace that links back to the ListS3 span, and the processors after it
   * (FetchS3Object, LogAttribute) are spans of the producer's trace.
   */
  @Test
  void customProcessorMovesTheFlowFileIntoTheProducersTraceFromS3Metadata() {
    String suffix = suffix();
    Flow flow = Flows.provision(nifi, "s3", suffix);
    List<Flows.SentObject> sent;
    try {
      sent = Flows.sendObjects(nifi, flow, 3, stack.objectStore());
      for (Flows.SentObject object : sent) {
        List<Span> producerTrace =
            awaitSpans(
                object.traceId(),
                spans -> spans.stream().anyMatch(span -> "Log".concat(suffix).equals(span.attributes().get("nifi.component.name"))));

        // the processor's span: parent and tracestate come from the object metadata
        Span processed =
            producerTrace.stream().filter(span -> span.name().equals("Process S3 Object")).findFirst().orElseThrow();
        assertThat(processed.parentSpanId()).isEqualTo(object.spanId());
        assertThat(processed.traceState()).isEqualTo(object.traceState());
        assertThat(processed.attributes()).containsEntry("s3.object.key", object.key());

        // FetchS3Object and LogAttribute continue it, in the producer's trace
        Span fetched = byComponent(producerTrace, "Fetch" + suffix);
        assertThat(fetched.parentSpanId()).isEqualTo(processed.spanId());
        assertThat(fetched.attributes())
            .containsEntry("nifi.component.type", "FetchS3Object")
            .containsEntry("nifi.attributes.filename", object.key());
        assertThat(byComponent(producerTrace, "Log" + suffix).parentSpanId()).isEqualTo(fetched.spanId());
        // the processor is named with NoOTEL: no extension span of its own
        assertThat(producerTrace).noneMatch(span -> span.name().contains("ContinueNoOTEL"));

        // ... and the span links to the ListS3 span, in the trace NiFi started for this object
        assertThat(processed.links()).hasSize(1);
        TempoClient.Link link = processed.links().get(0);
        assertThat(link.traceId()).isNotEqualTo(object.traceId());
        List<Span> nifiTrace =
            awaitSpans(
                link.traceId(),
                spans -> spans.stream().anyMatch(span -> span.spanId().equals(link.spanId())));
        Span listed = nifiTrace.stream().filter(span -> span.spanId().equals(link.spanId())).findFirst().orElseThrow();
        assertThat(listed.parentSpanId()).isEmpty();
        assertThat(listed.attributes())
            .containsEntry("nifi.component.name", "List" + suffix)
            .containsEntry("nifi.component.type", "ListS3")
            .containsEntry("nifi.attributes.filename", object.key());
        assertThat(nifiTrace)
            .noneMatch(span -> "Fetch".concat(suffix).equals(span.attributes().get("nifi.component.name")));
      }
    } finally {
      Flows.stop(nifi, flow);
    }
  }

  /**
   * Kafka, consuming, one producer: the producer put {@code traceparent} and {@code tracestate} into the headers of
   * the record. ConsumeKafka's flow file span continues that trace, and so does everything after it.
   */
  @Test
  void kafkaConsumeContinuesTheTraceOfTheProducerFromTheRecordHeaders() {
    String suffix = suffix();
    List<Flows.SentRecord> sent = Flows.sendRecords(stack.kafka(), Flows.kafkaTopic(suffix), 1, true);
    Flow flow = Flows.provision(nifi, "kafka-consume", suffix);
    List<Span> spans;
    try {
      spans = awaitTrace("Consume" + suffix, spansFor("Consume" + suffix, "Log" + suffix));
    } finally {
      Flows.stop(nifi, flow);
    }

    Flows.SentRecord record = sent.get(0);
    Span consumed = byComponent(spans, "Consume" + suffix);
    assertThat(consumed.attributes()).containsEntry("nifi.component.type", "ConsumeKafka");
    assertThat(consumed.traceId()).as("trace of the ConsumeKafka span").isEqualTo(record.traceId());
    assertThat(consumed.parentSpanId()).isEqualTo(record.spanId());
    assertThat(consumed.traceState()).isEqualTo(record.traceState());
    assertThat(consumed.links()).isEmpty();
    assertThat(byComponent(spans, "Log" + suffix).parentSpanId()).isEqualTo(consumed.spanId());
  }

  /**
   * Kafka, consuming, several producers: three records from three different traces are written into one flow file
   * (Processing Strategy DEMARCATOR, with a Header Name Pattern that does not match the trace headers: NiFi merges
   * records unless their headers that match the pattern differ, and with no pattern every header counts, so the
   * records of different traces would stay in separate flow files). A span cannot have three parents, so it starts a
   * trace of its own and links to the context of each record.
   */
  @Test
  void kafkaConsumeOfRecordsFromSeveralTracesIntoOneFlowFileLinksToEachOfThem() {
    String suffix = suffix();
    // the records are in the topic before the consumer starts, so one poll returns all three
    List<Flows.SentRecord> sent = Flows.sendRecords(stack.kafka(), Flows.kafkaTopic(suffix), 3, true);
    Flow flow = Flows.provision(nifi, "kafka-consume-batch", suffix);
    List<Span> spans;
    try {
      spans = awaitTrace("Consume" + suffix, spansFor("Consume" + suffix, "Log" + suffix));
    } finally {
      Flows.stop(nifi, flow);
    }

    Span consumed = byComponent(spans, "Consume" + suffix);
    assertThat(consumed.attributes()).containsEntry("nifi.component.type", "ConsumeKafka");
    assertThat(consumed.parentSpanId()).isEmpty();
    assertThat(sent).noneMatch(record -> record.traceId().equals(consumed.traceId()));
    assertThat(consumed.links())
        .containsExactlyInAnyOrderElementsOf(
            sent.stream().map(record -> new TempoClient.Link(record.traceId(), record.spanId())).toList());
    assertThat(byComponent(spans, "Log" + suffix).parentSpanId()).isEqualTo(consumed.spanId());
  }

  /**
   * Kafka, consuming, control: a record without trace context gives a trace of its own, as for any other processor.
   * This works without the Kafka instrumentation; it shows that the Kafka flow itself runs.
   */
  @Test
  void kafkaConsumeOfARecordWithoutTraceContextStartsANewTrace() {
    String suffix = suffix();
    Flows.sendRecords(stack.kafka(), Flows.kafkaTopic(suffix), 1, false);
    Flow flow = Flows.provision(nifi, "kafka-consume", suffix);
    List<Span> spans;
    try {
      spans = awaitTrace("Consume" + suffix, spansFor("Consume" + suffix, "Log" + suffix));
    } finally {
      Flows.stop(nifi, flow);
    }

    Span consumed = byComponent(spans, "Consume" + suffix);
    assertThat(consumed.attributes()).containsEntry("nifi.component.type", "ConsumeKafka");
    assertThat(consumed.parentSpanId()).isEmpty();
    assertThat(consumed.links()).isEmpty();
    assertThat(byComponent(spans, "Log" + suffix).parentSpanId()).isEqualTo(consumed.spanId());
  }

  /**
   * Kafka, publishing: the record that PublishKafka writes carries the flow's trace in its {@code traceparent} header,
   * and the producer's span is a span of that trace below the first processor.
   */
  @Test
  void kafkaPublishPutsTheTraceContextOfTheFlowFileIntoTheRecordHeaders() {
    String suffix = suffix();
    String topic = Flows.kafkaTopic(suffix);
    stack.kafka().createTopic(topic);
    Flow flow = Flows.provision(nifi, "kafka-publish", suffix);
    List<Span> spans;
    List<KafkaBroker.Message> published;
    try {
      Flows.send(nifi, flow, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      spans = awaitTrace("Generate" + suffix, spansFor("Generate" + suffix, "Publish" + suffix, "Log" + suffix));
      published = stack.kafka().read(topic, 1, Duration.ofSeconds(60));
    } finally {
      Flows.stop(nifi, flow);
    }

    Span generated = byComponent(spans, "Generate" + suffix);
    assertThat(byComponent(spans, "Publish" + suffix).attributes())
        .containsEntry("nifi.component.type", "PublishKafka");
    assertThat(published).as("records published to " + topic).hasSize(1);
    String traceparent = published.get(0).headers().get("traceparent");
    assertThat(traceparent).as("traceparent header of the published record").isNotNull();
    String[] parts = traceparent.split("-");
    assertThat(parts[1]).as("trace id in the traceparent header").isEqualTo(generated.traceId());

    // the span the producer started is in the flow's trace, below the first processor
    String producerSpanId = parts[2];
    List<Span> trace =
        awaitSpans(
            generated.traceId(),
            all -> all.stream().anyMatch(span -> span.spanId().equals(producerSpanId)));
    Span producer = trace.stream().filter(span -> span.spanId().equals(producerSpanId)).findFirst().orElseThrow();
    assertThat(isDescendant(producer, generated, trace)).isTrue();
  }

  /**
   * Kafka, publishing from a processor that has no span of its own (named with NoOTEL, README "Tags Options"): nothing
   * is current while it publishes, so the context the flow file carries is the only source. The record must still
   * carry the flow's trace, and the producer's span must be a child of the span of the processor before it.
   */
  @Test
  void kafkaPublishFromAProcessorWithoutASpanStillPutsTheTraceContextOfTheFlowFileIntoTheRecordHeaders() {
    String suffix = suffix();
    String topic = Flows.kafkaTopic(suffix);
    stack.kafka().createTopic(topic);
    Flow flow = Flows.provision(nifi, "kafka-publish-no-otel", suffix);
    List<Span> spans;
    List<KafkaBroker.Message> published;
    try {
      Flows.send(nifi, flow, 1, stack.listenHttpUri(), stack.objectStore(), stack.kafka());
      spans = awaitTrace("Generate" + suffix, spansFor("Generate" + suffix, "Log" + suffix));
      published = stack.kafka().read(topic, 1, Duration.ofSeconds(60));
    } finally {
      Flows.stop(nifi, flow);
    }

    Span generated = byComponent(spans, "Generate" + suffix);
    assertThat(spans).noneMatch(span -> "Publish-NoOTEL".concat(suffix).equals(span.attributes().get("nifi.component.name")));
    assertThat(published).as("records published to " + topic).hasSize(1);
    String traceparent = published.get(0).headers().get("traceparent");
    assertThat(traceparent).as("traceparent header of the published record").isNotNull();
    String[] parts = traceparent.split("-");
    assertThat(parts[1]).as("trace id in the traceparent header").isEqualTo(generated.traceId());

    String producerSpanId = parts[2];
    List<Span> trace =
        awaitSpans(
            generated.traceId(),
            all -> all.stream().anyMatch(span -> span.spanId().equals(producerSpanId)));
    Span producer = trace.stream().filter(span -> span.spanId().equals(producerSpanId)).findFirst().orElseThrow();
    assertThat(producer.parentSpanId()).isEqualTo(generated.spanId());
  }

  private static List<Span> componentSpans(List<Span> spans, String componentName) {
    return spans.stream()
        .filter(span -> componentName.equals(span.attributes().get("nifi.component.name")))
        .toList();
  }

  private static boolean isDescendant(Span span, Span ancestor, List<Span> all) {
    Span current = span;
    while (!current.parentSpanId().isEmpty()) {
      if (current.parentSpanId().equals(ancestor.spanId())) {
        return true;
      }
      String parentId = current.parentSpanId();
      current = all.stream().filter(s -> s.spanId().equals(parentId)).findFirst().orElse(null);
      if (current == null) {
        return false;
      }
    }
    return false;
  }

  private static String suffix() {
    return "-" + UUID.randomUUID().toString().substring(0, 8);
  }

  private static Predicate<List<Span>> spansFor(String... componentNames) {
    return spans ->
        List.of(componentNames).stream()
            .allMatch(
                name ->
                    spans.stream()
                        .anyMatch(span -> name.equals(span.attributes().get("nifi.component.name"))));
  }

  private static Span byComponent(List<Span> spans, String componentName) {
    return spans.stream()
        .filter(span -> componentName.equals(span.attributes().get("nifi.component.name")))
        .findFirst()
        .orElseThrow();
  }

  /** Polls Tempo until a trace that contains a span of {@code anchorComponent} satisfies {@code complete}. */
  private List<Span> awaitTrace(String anchorComponent, Predicate<List<Span>> complete) {
    AtomicReference<List<Span>> found = new AtomicReference<>();
    await("trace for " + anchorComponent)
        .atMost(Duration.ofMinutes(3))
        .pollInterval(Duration.ofSeconds(3))
        .until(
            () -> {
              for (String traceId :
                  tempo.search("{ span.nifi.component.name = \"" + anchorComponent + "\" }")) {
                List<Span> spans = tempo.spans(traceId);
                if (complete.test(spans)) {
                  found.set(spans);
                  return true;
                }
              }
              return false;
            });
    return found.get();
  }

  /** Polls Tempo until the given trace satisfies {@code complete}. */
  private List<Span> awaitSpans(String traceId, Predicate<List<Span>> complete) {
    AtomicReference<List<Span>> found = new AtomicReference<>();
    await("trace " + traceId)
        .atMost(Duration.ofMinutes(3))
        .pollInterval(Duration.ofSeconds(3))
        .until(
            () -> {
              List<Span> spans = tempo.spans(traceId);
              if (complete.test(spans)) {
                found.set(spans);
                return true;
              }
              return false;
            });
    return found.get();
  }
}
