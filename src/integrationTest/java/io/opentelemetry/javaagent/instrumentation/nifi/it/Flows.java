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
 *   <li>{@code external}: ListFile -> LogAttribute (ListFile is configured in
 *       external-propagation-processors; it lists one file that docker/compose.yml mounts)
 *   <li>{@code s3}: ListS3 -> ContinueTraceFromAttributes -> FetchS3Object -> LogAttribute (reads
 *       from the object store of docker/compose.yml; the objects carry a traceparent and tracestate
 *       as user metadata, which the test processor continues; it is named with NoOTEL, see its
 *       documentation)
 *   <li>{@code kafka-consume}: ConsumeKafka -> LogAttribute (one flow file per record; reads the topic
 *       {@code topic<suffix>} of the broker of docker/compose.yml)
 *   <li>{@code kafka-consume-batch}: like kafka-consume, but ConsumeKafka writes the records of a poll
 *       into one flow file (Processing Strategy DEMARCATOR, Header Name Pattern {@code app-.*}: records
 *       are merged unless the headers that match the pattern differ, and traceparent does not match)
 *   <li>{@code kafka-publish}: GenerateFlowFile -> PublishKafka -> LogAttribute (publishes to the topic
 *       {@code topic<suffix>})
 *   <li>{@code kafka-publish-no-otel}: like kafka-publish, but PublishKafka is named with the NoOTEL tag (no span of its
 *       own)
 * </ul>
 *
 * Flows that start with GenerateFlowFile, ListFile or ListS3 are on demand: that processor is never
 * scheduled, {@link #send} runs it once per message. Everything after it is running.
 */
final class Flows {
  static final List<String> NAMES =
      List.of(
          "chain",
          "no-otel",
          "split",
          "listen-http",
          "external",
          "s3",
          "kafka-consume",
          "kafka-consume-batch",
          "kafka-publish",
          "kafka-publish-no-otel");

  /** Bucket the {@code s3} flow reads. */
  static final String S3_BUCKET = "nifi-test";

  /** Port ListenHTTP listens on inside the NiFi container (published by docker/compose.yml). */
  static final String LISTEN_HTTP_CONTAINER_PORT = "8081";

  private static final String GENERATE = "org.apache.nifi.processors.standard.GenerateFlowFile";
  private static final String UPDATE_ATTRIBUTE = "org.apache.nifi.processors.attributes.UpdateAttribute";
  private static final String LOG_ATTRIBUTE = "org.apache.nifi.processors.standard.LogAttribute";
  private static final String SPLIT_TEXT = "org.apache.nifi.processors.standard.SplitText";
  private static final String LISTEN_HTTP = "org.apache.nifi.processors.standard.ListenHTTP";
  private static final String LIST_FILE = "org.apache.nifi.processors.standard.ListFile";
  private static final String LIST_S3 = "org.apache.nifi.processors.aws.s3.ListS3";
  private static final String FETCH_S3 = "org.apache.nifi.processors.aws.s3.FetchS3Object";
  private static final String KAFKA_CONNECTION = "org.apache.nifi.kafka.service.Kafka3ConnectionService";
  private static final String CONSUME_KAFKA = "org.apache.nifi.kafka.processors.ConsumeKafka";
  private static final String PUBLISH_KAFKA = "org.apache.nifi.kafka.processors.PublishKafka";
  private static final String AWS_CREDENTIALS =
      "org.apache.nifi.processors.aws.credentials.provider.service.AWSCredentialsProviderControllerService";
  private static final String CONTINUE_TRACE =
      "io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.ContinueTraceFromAttributes";

  record Flow(String name, String groupName, String groupId, List<Processor> processors) {
    Processor entry() {
      return processors.stream()
          .filter(
              p ->
                  p.type().equals(GENERATE)
                      || p.type().equals(LISTEN_HTTP)
                      || p.type().equals(LIST_FILE)
                      || p.type().equals(LIST_S3)
                      || p.type().equals(CONSUME_KAFKA))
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
            generator(nifi, groupId, "Generate" + suffix, Map.of("Data Format", "Text", "Custom Text", "one\ntwo\nthree\n"));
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
      case "external" -> {
        Processor list =
            nifi.createProcessor(
                groupId,
                LIST_FILE,
                "ListFile" + suffix,
                // one file that docker/compose.yml always mounts (NiFi 1.x listed the test NAR in extensions/)
                Map.of("Input Directory", "/opt/nifi/otel", "File Filter", "bootstrap-otel\\.conf"),
                List.of(),
                "0 sec");
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, list, log, "success");
        processors.addAll(List.of(list, log));
      }
      case "s3" -> {
        // NiFi 2.x has no access key properties on the S3 processors: credentials come from a controller service.
        String credentials =
            nifi.createControllerService(
                groupId,
                AWS_CREDENTIALS,
                "Credentials" + suffix,
                Map.of(
                    "Access Key ID", ObjectStore.ACCESS_KEY,
                    "Secret Access Key", ObjectStore.SECRET_KEY));
        Map<String, String> s3 =
            Map.of(
                "Bucket", S3_BUCKET,
                "Region", ObjectStore.REGION,
                "AWS Credentials Provider Service", credentials,
                "Endpoint Override URL", ObjectStore.NIFI_ENDPOINT,
                // the object store is reached as http://minio:9000, not as <bucket>.minio
                "Use Path Style Access", "true");
        Map<String, String> listProperties = new java.util.HashMap<>(s3);
        listProperties.put("Write User Metadata", "true");
        Processor list =
            nifi.createProcessor(groupId, LIST_S3, "List" + suffix, listProperties, List.of(), "0 sec");
        Processor fetch =
            nifi.createProcessor(
                groupId, FETCH_S3, "Fetch" + suffix, s3, List.of("failure"), "0 sec");
        Processor continueTrace =
            nifi.createProcessor(
                groupId, CONTINUE_TRACE, "ContinueNoOTEL" + suffix, Map.of(), List.of(), "0 sec");
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, list, continueTrace, "success");
        nifi.connect(groupId, continueTrace, fetch, "success");
        nifi.connect(groupId, fetch, log, "success");
        processors.addAll(List.of(list, continueTrace, fetch, log));
      }
      case "kafka-consume", "kafka-consume-batch" -> {
        Map<String, String> properties = new java.util.HashMap<>();
        properties.put("Kafka Connection Service", kafkaConnection(nifi, groupId, suffix));
        properties.put("Group ID", "group" + suffix);
        properties.put("Topics", kafkaTopic(suffix));
        // a topic that has records before the consumer starts is read from the first record
        properties.put("auto.offset.reset", "earliest");
        if (name.equals("kafka-consume-batch")) {
          properties.put("Processing Strategy", "DEMARCATOR");
          properties.put("Message Demarcator", "\n");
          // Without a Header Name Pattern every header (traceparent too) is part of the key that decides which records
          // are merged, so records from different traces never share a flow file. With a pattern only the headers that
          // match it count: the records below have none, so they merge although their trace headers differ.
          properties.put("Header Name Pattern", "app-.*");
        }
        Processor consume =
            nifi.createProcessor(groupId, CONSUME_KAFKA, "Consume" + suffix, properties, List.of(), "0 sec");
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, consume, log, "success");
        processors.addAll(List.of(consume, log));
      }
      case "kafka-publish", "kafka-publish-no-otel" -> {
        Processor generate = generator(nifi, groupId, "Generate" + suffix, Map.of());
        Processor publish =
            nifi.createProcessor(
                groupId,
                PUBLISH_KAFKA,
                (name.equals("kafka-publish") ? "Publish" : "Publish-NoOTEL") + suffix,
                Map.of(
                    "Kafka Connection Service", kafkaConnection(nifi, groupId, suffix),
                    "Topic Name", kafkaTopic(suffix),
                    "Transactions Enabled", "false"),
                List.of("failure"),
                "0 sec");
        Processor log = logAttribute(nifi, groupId, "Log" + suffix);
        nifi.connect(groupId, generate, publish, "success");
        nifi.connect(groupId, publish, log, "success");
        processors.addAll(List.of(generate, publish, log));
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

  /** The topic the Kafka flows with this suffix read from or publish to. */
  static String kafkaTopic(String suffix) {
    return "topic" + suffix;
  }

  private static String kafkaConnection(NiFiClient nifi, String groupId, String suffix) {
    return nifi.createControllerService(
        groupId,
        KAFKA_CONNECTION,
        "Kafka" + suffix,
        Map.of("bootstrap.servers", KafkaBroker.NIFI_BOOTSTRAP, "security.protocol", "PLAINTEXT"));
  }

  static Optional<Flow> find(NiFiClient nifi, String name, String suffix) {
    String groupName = name + suffix;
    return nifi.findChildGroup(nifi.rootGroupId(), groupName)
        .map(groupId -> new Flow(name, groupName, groupId, nifi.processors(groupId)));
  }

  /** Starts everything except the generator/lister, which only runs when data is sent. */
  static void start(NiFiClient nifi, Flow flow) {
    for (Processor processor : flow.processors()) {
      if (!processor.type().equals(GENERATE)
          && !processor.type().equals(LIST_FILE)
          && !processor.type().equals(LIST_S3)) {
        nifi.setProcessorState(processor.id(), "RUNNING");
      }
    }
  }

  static void stop(NiFiClient nifi, Flow flow) {
    nifi.setGroupState(flow.groupId(), "STOPPED");
  }

  /**
   * Sends {@code count} messages into the flow. Returns the trace IDs that were handed to NiFi in a
   * {@code traceparent} header (HTTP flows), as {@code traceparent} user metadata of the stored
   * objects (s3 flow) or as {@code traceparent} header of the Kafka records (kafka-consume flows); for
   * the other flows NiFi starts the trace.
   */
  static List<String> send(
      NiFiClient nifi,
      Flow flow,
      int count,
      URI listenHttpUri,
      ObjectStore objectStore,
      KafkaBroker kafka) {
    List<String> traceIds = new ArrayList<>();
    if (flow.name().equals("s3")) {
      sendObjects(nifi, flow, count, objectStore).forEach(sent -> traceIds.add(sent.traceId()));
      return traceIds;
    }
    if (flow.name().startsWith("kafka-consume")) {
      sendRecords(kafka, kafkaTopic(flow.groupName().substring(flow.name().length())), count, true)
          .forEach(sent -> traceIds.add(sent.traceId()));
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

  /** An object stored for the s3 flow, with the trace context the "producer" put in its metadata. */
  record SentObject(String key, String traceId, String spanId, String traceState) {}

  /**
   * Stores {@code count} objects with {@code traceparent} and {@code tracestate} user metadata, then
   * runs ListS3 once to pick them up.
   */
  static List<SentObject> sendObjects(
      NiFiClient nifi, Flow flow, int count, ObjectStore objectStore) {
    objectStore.createBucket(S3_BUCKET);
    String batch = HexFormat.of().formatHex(randomBytes(4));
    List<SentObject> sent = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      TraceParent traceParent = TraceParent.random();
      String key = "object-" + batch + "-" + i + ".txt";
      String traceState = "producer=" + traceParent.traceId().substring(0, 8);
      objectStore.put(
          S3_BUCKET,
          key,
          "object " + i,
          Map.of("traceparent", traceParent.header(), "tracestate", traceState));
      sent.add(new SentObject(key, traceParent.traceId(), traceParent.spanId(), traceState));
    }
    runOnce(nifi, flow.entry());
    return sent;
  }

  /** A record stored for the kafka-consume flows, with the trace context the "producer" put in its headers. */
  record SentRecord(String traceId, String spanId, String traceState) {}

  /**
   * Publishes {@code count} records to the topic (which is created if needed). With {@code withContext}
   * each record carries its own {@code traceparent} and {@code tracestate} headers, as if a traced producer
   * had sent it; without, the record has no headers.
   */
  static List<SentRecord> sendRecords(KafkaBroker kafka, String topic, int count, boolean withContext) {
    kafka.createTopic(topic);
    List<SentRecord> sent = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      if (withContext) {
        TraceParent traceParent = TraceParent.random();
        String traceState = "producer=" + traceParent.traceId().substring(0, 8);
        kafka.send(
            topic,
            "record " + i,
            Map.of("traceparent", traceParent.header(), "tracestate", traceState));
        sent.add(new SentRecord(traceParent.traceId(), traceParent.spanId(), traceState));
      } else {
        kafka.send(topic, "record " + i, Map.of());
      }
    }
    return sent;
  }

  private static byte[] randomBytes(int length) {
    byte[] bytes = new byte[length];
    ThreadLocalRandom.current().nextBytes(bytes);
    return bytes;
  }

  /** A new W3C trace context. */
  private record TraceParent(String traceId, String spanId, String header) {
    static TraceParent random() {
      HexFormat hex = HexFormat.of();
      String traceId = hex.formatHex(randomBytes(16));
      String spanId = hex.formatHex(randomBytes(8));
      return new TraceParent(traceId, spanId, "00-" + traceId + "-" + spanId + "-01");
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
