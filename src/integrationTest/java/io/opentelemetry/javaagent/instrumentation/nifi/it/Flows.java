package io.opentelemetry.javaagent.instrumentation.nifi.it;

import io.opentelemetry.javaagent.instrumentation.nifi.it.NiFiClient.HttpStatusException;
import io.opentelemetry.javaagent.instrumentation.nifi.it.NiFiClient.Processor;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * The small flows used by the tests and by the command line tool. Each flow is one process group
 * named after the flow (plus an optional suffix, so tests can run side by side).
 *
 * <ul>
 *   <li>{@code chain}: GenerateFlowFile -> UpdateAttribute -> LogAttribute
 *   <li>{@code no-otel}: like chain, but the UpdateAttribute is named with the NoOTEL tag
 *   <li>{@code split}: GenerateFlowFile -> SplitText -> LogAttribute (SplitText is configured in
 *       use-links-processors)
 *   <li>{@code listen-http}: ListenHTTP -> LogAttribute (input arrives over HTTP)
 * </ul>
 *
 * Flows that start with GenerateFlowFile are on demand: the generator is never scheduled, {@link
 * #send} runs it once per message. Everything after it is running.
 */
final class Flows {
  static final List<String> NAMES = List.of("chain", "no-otel", "split", "listen-http");

  /** Port ListenHTTP listens on inside the NiFi container (published by docker/compose.yml). */
  static final String LISTEN_HTTP_CONTAINER_PORT = "8081";

  private static final String GENERATE = "org.apache.nifi.processors.standard.GenerateFlowFile";
  private static final String UPDATE_ATTRIBUTE = "org.apache.nifi.processors.attributes.UpdateAttribute";
  private static final String LOG_ATTRIBUTE = "org.apache.nifi.processors.standard.LogAttribute";
  private static final String SPLIT_TEXT = "org.apache.nifi.processors.standard.SplitText";
  private static final String LISTEN_HTTP = "org.apache.nifi.processors.standard.ListenHTTP";

  record Flow(String name, String groupName, String groupId, List<Processor> processors) {
    Processor entry() {
      return processors.stream()
          .filter(p -> p.type().equals(GENERATE) || p.type().equals(LISTEN_HTTP))
          .findFirst()
          .orElseThrow();
    }

    boolean acceptsHttp() {
      return entry().type().equals(LISTEN_HTTP);
    }
  }

  private Flows() {}

  static Flow provision(NiFiClient nifi, String name, String suffix) {
    String rootId = nifi.rootGroupId();
    String groupName = name + suffix;
    if (nifi.findChildGroup(rootId, groupName).isPresent()) {
      throw new IllegalStateException("Flow '" + groupName + "' already exists");
    }
    String groupId = nifi.createProcessGroup(rootId, groupName);
    List<Processor> processors = new ArrayList<>();
    switch (name) {
      case "chain" -> {
        Processor generate = generator(nifi, groupId, "Generate" + suffix, Map.of());
        Processor update = updateAttribute(nifi, groupId, "Update" + suffix);
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, generate, update, "success");
        nifi.connect(groupId, update, log, "success");
        processors.addAll(List.of(generate, update, log));
      }
      case "no-otel" -> {
        Processor generate = generator(nifi, groupId, "Generate" + suffix, Map.of());
        Processor silent = updateAttribute(nifi, groupId, "Silent-NoOTEL" + suffix);
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, generate, silent, "success");
        nifi.connect(groupId, silent, log, "success");
        processors.addAll(List.of(generate, silent, log));
      }
      case "split" -> {
        Processor generate =
            generator(nifi, groupId, "Generate" + suffix, Map.of("Data Format", "Text", "generate-ff-custom-text", "one\ntwo\nthree\n"));
        Processor split =
            nifi.createProcessor(
                groupId,
                SPLIT_TEXT,
                "Split" + suffix,
                Map.of("Line Split Count", "1"),
                List.of("failure", "original"),
                "0 sec");
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, generate, split, "success");
        nifi.connect(groupId, split, log, "splits");
        processors.addAll(List.of(generate, split, log));
      }
      case "listen-http" -> {
        Processor listen =
            nifi.createProcessor(
                groupId,
                LISTEN_HTTP,
                "Listen" + suffix,
                Map.of("Listening Port", LISTEN_HTTP_CONTAINER_PORT),
                List.of(),
                "0 sec");
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, listen, log, "success");
        processors.addAll(List.of(listen, log));
      }
      default -> throw new IllegalArgumentException("Unknown flow '" + name + "'. Flows: " + NAMES);
    }
    Flow flow = new Flow(name, groupName, groupId, processors);
    List<String> problems = nifi.validationErrors(groupId);
    if (!problems.isEmpty()) {
      throw new IllegalStateException("Flow '" + groupName + "' is not valid: " + problems);
    }
    start(nifi, flow);
    return flow;
  }

  static Optional<Flow> find(NiFiClient nifi, String name, String suffix) {
    String groupName = name + suffix;
    return nifi.findChildGroup(nifi.rootGroupId(), groupName)
        .map(groupId -> new Flow(name, groupName, groupId, nifi.processors(groupId)));
  }

  /** Starts everything except the generator, which only runs when data is sent. */
  static void start(NiFiClient nifi, Flow flow) {
    for (Processor processor : flow.processors()) {
      if (!processor.type().equals(GENERATE)) {
        nifi.setProcessorState(processor.id(), "RUNNING");
      }
    }
  }

  static void stop(NiFiClient nifi, Flow flow) {
    nifi.setGroupState(flow.groupId(), "STOPPED");
  }

  /**
   * Sends {@code count} messages into the flow. Returns the trace IDs that were handed to NiFi in a
   * {@code traceparent} header (HTTP flows only; for the others NiFi starts the trace).
   */
  static List<String> send(NiFiClient nifi, Flow flow, int count, URI listenHttpUri) {
    List<String> traceIds = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      if (flow.acceptsHttp()) {
        traceIds.add(post(listenHttpUri, "message " + i));
      } else {
        runOnce(nifi, flow.entry());
      }
    }
    return traceIds;
  }

  private static void runOnce(NiFiClient nifi, Processor generator) {
    for (int attempt = 0; ; attempt++) {
      try {
        nifi.setProcessorState(generator.id(), "RUN_ONCE");
        return;
      } catch (HttpStatusException e) {
        // 409: the previous run has not finished yet
        if (e.status != 409 || attempt >= 40) {
          throw e;
        }
        NiFiClient.sleep(250);
      }
    }
  }

  /** POSTs to ListenHTTP with a new W3C trace context; returns its trace ID. */
  private static String post(URI listenHttpUri, String body) {
    HexFormat hex = HexFormat.of();
    byte[] traceId = new byte[16];
    byte[] spanId = new byte[8];
    ThreadLocalRandom.current().nextBytes(traceId);
    ThreadLocalRandom.current().nextBytes(spanId);
    String trace = hex.formatHex(traceId);
    HttpRequest request =
        HttpRequest.newBuilder(listenHttpUri.resolve("/contentListener"))
            .header("traceparent", "00-" + trace + "-" + hex.formatHex(spanId) + "-01")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    // ListenHTTP opens its port a little after the processor is started: retry while it is down.
    for (int attempt = 0; ; attempt++) {
      try {
        HttpResponse<String> response =
            HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
          throw new IllegalStateException("ListenHTTP answered " + response.statusCode());
        }
        return trace;
      } catch (IOException e) {
        if (attempt >= 60) {
          throw new IllegalStateException("Cannot reach ListenHTTP at " + listenHttpUri, e);
        }
        NiFiClient.sleep(500);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
  }

  private static Processor generator(
      NiFiClient nifi, String groupId, String name, Map<String, String> extraProperties) {
    Map<String, String> properties = new java.util.HashMap<>(extraProperties);
    properties.put("File Size", "10 B");
    return nifi.createProcessor(groupId, GENERATE, name, properties, List.of(), "0 sec");
  }

  private static Processor updateAttribute(NiFiClient nifi, String groupId, String name) {
    return nifi.createProcessor(
        groupId, UPDATE_ATTRIBUTE, name, Map.of("test.attr", "hello"), List.of("failure"), "0 sec");
  }

  private static Processor logAttribute(NiFiClient nifi, String groupId, String name) {
    return nifi.createProcessor(groupId, LOG_ATTRIBUTE, name, Map.of(), List.of("success"), "0 sec");
  }
}
