package io.opentelemetry.javaagent.instrumentation.nifi.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.opentelemetry.javaagent.instrumentation.nifi.it.NiFiClient.Processor;
import io.opentelemetry.javaagent.instrumentation.nifi.it.TempoClient.Span;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Runs NiFi 1.22 with the OpenTelemetry Java agent and this extension, as described in README.md,
 * builds small flows through the NiFi REST API and checks the resulting spans in Tempo.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class NiFiTracingIT {
  private static final String GENERATE = "org.apache.nifi.processors.standard.GenerateFlowFile";
  private static final String UPDATE_ATTRIBUTE = "org.apache.nifi.processors.attributes.UpdateAttribute";
  private static final String LOG_ATTRIBUTE = "org.apache.nifi.processors.standard.LogAttribute";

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
    String id = shortId();
    String group = "group-" + id;
    String generateName = "Generate-" + id;
    String updateName = "Update-" + id;
    String logName = "Log-" + id;

    String groupId = nifi.createProcessGroup(nifi.rootGroupId(), group);
    Processor generate =
        nifi.createProcessor(
            groupId, GENERATE, generateName, Map.of("File Size", "10 B"), List.of(), "2 sec");
    Processor update =
        nifi.createProcessor(
            groupId,
            UPDATE_ATTRIBUTE,
            updateName,
            Map.of("test.attr", "hello"),
            List.of("failure"),
            "0 sec");
    Processor log =
        nifi.createProcessor(groupId, LOG_ATTRIBUTE, logName, Map.of(), List.of("success"), "0 sec");
    nifi.connect(groupId, generate, update, "success");
    nifi.connect(groupId, update, log, "success");

    List<Span> spans;
    nifi.setGroupState(groupId, "RUNNING");
    try {
      spans = awaitTrace(generateName, spansNamed(generateName, updateName, logName));
    } finally {
      nifi.setGroupState(groupId, "STOPPED");
    }

    Span generated = byComponent(spans, generateName);
    Span updated = byComponent(spans, updateName);
    Span logged = byComponent(spans, logName);

    assertThat(generated.name()).isEqualTo("GenerateFlowFile:" + generateName);
    assertThat(updated.name()).isEqualTo("UpdateAttribute:" + updateName);
    assertThat(logged.name()).isEqualTo("LogAttribute:" + logName);
    assertThat(List.of(generated, updated, logged)).allSatisfy(span -> {
      assertThat(span.serviceName()).isEqualTo("nifi");
      assertThat(span.attributes()).containsEntry("nifi.processgroup.name", group);
    });
    assertThat(generated.attributes())
        .containsEntry("nifi.component.id", generate.id())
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
    String id = shortId();
    String generateName = "Generate-" + id;
    String silentName = "Silent-NoOTEL-" + id;
    String logName = "Log-" + id;

    String groupId = nifi.createProcessGroup(nifi.rootGroupId(), "group-" + id);
    Processor generate =
        nifi.createProcessor(
            groupId, GENERATE, generateName, Map.of("File Size", "10 B"), List.of(), "2 sec");
    Processor silent =
        nifi.createProcessor(
            groupId, UPDATE_ATTRIBUTE, silentName, Map.of(), List.of("failure"), "0 sec");
    Processor log =
        nifi.createProcessor(groupId, LOG_ATTRIBUTE, logName, Map.of(), List.of("success"), "0 sec");
    nifi.connect(groupId, generate, silent, "success");
    nifi.connect(groupId, silent, log, "success");

    List<Span> spans;
    nifi.setGroupState(groupId, "RUNNING");
    try {
      spans = awaitTrace(generateName, spansNamed(generateName, logName));
    } finally {
      nifi.setGroupState(groupId, "STOPPED");
    }

    assertThat(spans).extracting(span -> span.attributes().get("nifi.component.name"))
        .doesNotContain(silentName);
    assertThat(tempo.search("{ span.nifi.component.name = \"" + silentName + "\" }")).isEmpty();
  }

  private static String shortId() {
    return UUID.randomUUID().toString().substring(0, 8);
  }

  private static Predicate<List<Span>> spansNamed(String... componentNames) {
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
}
