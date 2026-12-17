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
 *   <li>{@code s3}: ListS3 -> FetchS3Object -> LogAttribute (reads from the object store of
 *       docker/compose.yml; ListS3 is configured in external-propagation-processors)
 * </ul>
 *
 * Flows that start with GenerateFlowFile or ListS3 are on demand: that processor is never
 * scheduled, {@link #send} runs it once per message. Everything after it is running.
 */
final class Flows {
  static final List<String> NAMES = List.of("chain", "no-otel", "split", "listen-http", "s3");

  /** Bucket the {@code s3} flow reads. */
  static final String S3_BUCKET = "nifi-test";

  /** Port ListenHTTP listens on inside the NiFi container (published by docker/compose.yml). */
  static final String LISTEN_HTTP_CONTAINER_PORT = "8081";

  private static final String GENERATE = "org.apache.nifi.processors.standard.GenerateFlowFile";
  private static final String UPDATE_ATTRIBUTE = "org.apache.nifi.processors.attributes.UpdateAttribute";
  private static final String LOG_ATTRIBUTE = "org.apache.nifi.processors.standard.LogAttribute";
  private static final String SPLIT_TEXT = "org.apache.nifi.processors.standard.SplitText";
  private static final String LISTEN_HTTP = "org.apache.nifi.processors.standard.ListenHTTP";
  private static final String LIST_S3 = "org.apache.nifi.processors.aws.s3.ListS3";
  private static final String FETCH_S3 = "org.apache.nifi.processors.aws.s3.FetchS3Object";

  record Flow(String name, String groupName, String groupId, List<Processor> processors) {
    Processor entry() {
      return processors.stream()
          .filter(
              p ->
                  p.type().equals(GENERATE)
                      || p.type().equals(LISTEN_HTTP)
                      || p.type().equals(LIST_S3))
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
      case "s3" -> {
        Map<String, String> s3 =
            Map.of(
                "Bucket", S3_BUCKET,
                "Region", ObjectStore.REGION,
                "Access Key", ObjectStore.ACCESS_KEY,
                "Secret Key", ObjectStore.SECRET_KEY,
                "Endpoint Override URL", ObjectStore.NIFI_ENDPOINT);
        Map<String, String> listProperties = new java.util.HashMap<>(s3);
        listProperties.put("write-s3-user-metadata", "true");
        Processor list =
            nifi.createProcessor(groupId, LIST_S3, "List" + suffix, listProperties, List.of(), "0 sec");
        Processor fetch =
            nifi.createProcessor(
                groupId, FETCH_S3, "Fetch" + suffix, s3, List.of("failure"), "0 sec");
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, list, fetch, "success");
        nifi.connect(groupId, fetch, log, "success");
        processors.addAll(List.of(list, fetch, log));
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

  /** Starts everything except the generator/lister, which only runs when data is sent. */
  static void start(NiFiClient nifi, Flow flow) {
    for (Processor processor : flow.processors()) {
      if (!processor.type().equals(GENERATE) && !processor.type().equals(LIST_S3)) {
        nifi.setProcessorState(processor.id(), "RUNNING");
      }
    }
  }

  static void stop(NiFiClient nifi, Flow flow) {
    nifi.setGroupState(flow.groupId(), "STOPPED");
  }

  /**
   * Sends {@code count} messages into the flow. Returns the trace IDs that were handed to NiFi in a
   * {@code traceparent} header (HTTP flows) or as {@code traceparent} user metadata of the stored
   * objects (s3 flow); for the other flows NiFi starts the trace.
   */
  static List<String> send(
      NiFiClient nifi, Flow flow, int count, URI listenHttpUri, ObjectStore objectStore) {
    List<String> traceIds = new ArrayList<>();
    if (flow.name().equals("s3")) {
      objectStore.createBucket(S3_BUCKET);
      String batch = HexFormat.of().formatHex(randomBytes(4));
      for (int i = 0; i < count; i++) {
        TraceParent traceParent = TraceParent.random();
        objectStore.put(
            S3_BUCKET,
            "object-" + batch + "-" + i + ".txt",
            "object " + i,
            Map.of("traceparent", traceParent.header()));
        traceIds.add(traceParent.traceId());
      }
      runOnce(nifi, flow.entry());
      return traceIds;
    }
    for (int i = 0; i < count; i++) {
      if (flow.acceptsHttp()) {
        traceIds.add(post(listenHttpUri, "message " + i));
      } else {
        runOnce(nifi, flow.entry());
      }
    }
    return traceIds;
  }

  private static byte[] randomBytes(int length) {
    byte[] bytes = new byte[length];
    ThreadLocalRandom.current().nextBytes(bytes);
    return bytes;
  }

  /** A new W3C trace context. */
  private record TraceParent(String traceId, String header) {
    static TraceParent random() {
      HexFormat hex = HexFormat.of();
      String traceId = hex.formatHex(randomBytes(16));
      return new TraceParent(traceId, "00-" + traceId + "-" + hex.formatHex(randomBytes(8)) + "-01");
    }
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
    TraceParent traceParent = TraceParent.random();
    HttpRequest request =
        HttpRequest.newBuilder(listenHttpUri.resolve("/contentListener"))
            .header("traceparent", traceParent.header())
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
        return traceParent.traceId();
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
