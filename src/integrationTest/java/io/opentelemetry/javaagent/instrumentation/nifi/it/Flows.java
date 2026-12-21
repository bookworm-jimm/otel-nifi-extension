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
 * scheduled, {@link #send} runs it once per message. Everything after it is running. The exception is the
 * {@code byte-budget} flow, whose ListS3 runs continuously and lists the files that {@link #send} stores.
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
          "kafka-publish-no-otel",
          "byte-budget");

  /**
   * Bucket the {@code byte-budget} flow with this group name reads: one bucket per flow, so a new flow does not
   * list the files that an earlier one has seen.
   */
  static String byteBudgetBucket(String groupName) {
    return groupName.toLowerCase(java.util.Locale.ROOT);
  }

  /** Directories in the NiFi container where the {@code byte-budget} flow writes records and dead letters. */
  static final String BYTE_BUDGET_OUT_DIR = "/tmp/byte-budget/out";

  static final String BYTE_BUDGET_DEAD_DIR = "/tmp/byte-budget/dead";

  /** What the {@code byte-budget} flow does with a file it wrote to one of these directories once the record is done. */
  enum WrittenFiles {
    /** DeleteFile removes it, so a long run does not fill the disk. */
    DELETE,
    /** It stays, for checks that read what was written. */
    KEEP
  }

  /** Redis as the NiFi container sees it, and the database number of the ledger. */
  static final String BYTE_BUDGET_REDIS = "redis:6379";

  static final String BYTE_BUDGET_REDIS_DATABASE = "1";

  /**
   * Starting values of the parameters that the budget service reads. Small, so a few files fill the budgets:
   * the real flow uses 1 GB each.
   */
  static final Map<String, String> BYTE_BUDGET_PARAMETERS =
      Map.of(
          "file.limit.bytes", "1 MB",
          "record.limit.bytes", "1 MB",
          "record.bytes.multiplier", "1.0");

  /** Longest string Jolt reads: a record of the demo data can be 200 MB. */
  static final String BYTE_BUDGET_MAX_STRING_LENGTH = "250 MB";

  /**
   * The constant the flow's Jolt step multiplies {@code number_to_multiply} by to get {@code
   * multiplied_number}. The work between the split and the release of the record bytes.
   */
  static final int BYTE_BUDGET_MULTIPLY_BY = 7;

  /** Jolt specification of that step: add {@code multiplied_number} to the record. */
  static final String BYTE_BUDGET_JOLT_SPEC =
      "{\"multiplied_number\":\"=multiply(@(1,number_to_multiply)," + BYTE_BUDGET_MULTIPLY_BY + ")\"}";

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
  private static final String DELETE_S3 = "org.apache.nifi.processors.aws.s3.DeleteS3Object";
  private static final String KAFKA_CONNECTION = "org.apache.nifi.kafka.service.Kafka3ConnectionService";
  private static final String CONSUME_KAFKA = "org.apache.nifi.kafka.processors.ConsumeKafka";
  private static final String PUBLISH_KAFKA = "org.apache.nifi.kafka.processors.PublishKafka";
  private static final String AWS_CREDENTIALS =
      "org.apache.nifi.processors.aws.credentials.provider.service.AWSCredentialsProviderControllerService";
  private static final String CONTINUE_TRACE =
      "io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.ContinueTraceFromAttributes";
  private static final String BUDGET_PACKAGE = "io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.bytebudget.";
  private static final String ACQUIRE_BUDGET = BUDGET_PACKAGE + "AcquireByteBudget";
  private static final String HANDOFF_BUDGET = BUDGET_PACKAGE + "HandoffByteBudget";
  private static final String RELEASE_BUDGET = BUDGET_PACKAGE + "ReleaseByteBudget";
  private static final String BUDGET_SERVICE = BUDGET_PACKAGE + "RedisByteBudgetService";
  private static final String REDIS_POOL = "org.apache.nifi.redis.service.RedisConnectionPoolService";
  private static final String SPLIT_AVRO = "org.apache.nifi.processors.avro.SplitAvro";
  private static final String CONVERT_RECORD = "org.apache.nifi.processors.standard.ConvertRecord";
  private static final String JOLT_TRANSFORM_JSON = "org.apache.nifi.processors.jolt.JoltTransformJSON";
  private static final String AVRO_READER = "org.apache.nifi.avro.AvroReader";
  private static final String JSON_WRITER = "org.apache.nifi.json.JsonRecordSetWriter";
  private static final String ROUTE_ON_ATTRIBUTE = "org.apache.nifi.processors.standard.RouteOnAttribute";
  private static final String PUT_FILE = "org.apache.nifi.processors.standard.PutFile";
  private static final String DELETE_FILE = "org.apache.nifi.processors.standard.DeleteFile";
  private static final String FIFO = "org.apache.nifi.prioritizer.FirstInFirstOutPrioritizer";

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

  /**
   * The {@code byte-budget} flow. Its ListS3 starts at once and lists its bucket every 15 seconds, and ListS3 fails
   * while the bucket is missing, so the bucket is created first.
   */
  static Flow provisionByteBudget(
      NiFiClient nifi, String suffix, ObjectStore objectStore, WrittenFiles writtenFiles) {
    String groupName = "byte-budget" + suffix;
    objectStore.createBucket(byteBudgetBucket(groupName));
    String groupId = createGroup(nifi, groupName);
    return validateAndStart(
        nifi,
        new Flow("byte-budget", groupName, groupId, byteBudget(nifi, groupId, groupName, suffix, writtenFiles)));
  }

  static Flow provision(NiFiClient nifi, String name, String suffix) {
    if (name.equals("byte-budget")) {
      throw new IllegalArgumentException("The byte-budget flow needs its bucket: use provisionByteBudget");
    }
    String groupName = name + suffix;
    String groupId = createGroup(nifi, groupName);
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
    return validateAndStart(nifi, new Flow(name, groupName, groupId, processors));
  }

  /** A new process group with this name in the root group; fails if it exists. Returns its id. */
  private static String createGroup(NiFiClient nifi, String groupName) {
    String rootId = nifi.rootGroupId();
    if (nifi.findChildGroup(rootId, groupName).isPresent()) {
      throw new IllegalStateException("Flow '" + groupName + "' already exists");
    }
    return nifi.createProcessGroup(rootId, groupName);
  }

  private static Flow validateAndStart(NiFiClient nifi, Flow flow) {
    List<String> problems = nifi.validationErrors(flow.groupId());
    if (!problems.isEmpty()) {
      throw new IllegalStateException("Flow '" + flow.groupName() + "' is not valid: " + problems);
    }
    start(nifi, flow);
    return flow;
  }

  /**
   * The byte-budget flow (docs/byte-budget-flow-control.md). The file gate, the handoff and the
   * releases use a budget service that keeps the ledger in Redis database {@value
   * #BYTE_BUDGET_REDIS_DATABASE}; its limits and the multiplier are parameters of a parameter context named after
   * the group.
   *
   * ListS3 runs continuously (every 15 seconds) and lists the files that {@link #send} stores in the bucket. Each
   * file is deleted from the bucket right after it is fetched, so the listing does not grow with the files that
   * went through (ListS3 lists the whole bucket every time). On the canvas the main path runs left to right in the
   * top row and the failure and side paths go down:
   *
   * <pre>
   * ListS3 -> Acquire(file) -> FetchS3Object -> DeleteS3Object -> Handoff -> SplitAvro
   *   DeleteS3Object failure -> Handoff   (the data is in NiFi: a failed cleanup does not stop the file)
   *   FetchS3Object failure -> Release(file) -> DeadLetter
   *   SplitAvro failure     -> Release(batch) -> DeadLetter
   *   SplitAvro original    -> ZeroRecords?  -> Release(batch)
   *   SplitAvro split       -> NameRecord -> ConvertRecord(Avro to JSON) -> JoltTransformJSON
   *                         -> SimulatedWrite
   *     ok     -> PutFile -> Release(record) -> DeleteFile(out)
   *     failed -> Release(record) -> DeadLetter -> DeleteFile(dead)   (ConvertRecord, Jolt and PutFile failure too)
   * </pre>
   *
   * ConvertRecord and JoltTransformJSON are the work between the split and the release of the record bytes: the
   * record, which has the field {@code number_to_multiply}, is converted to JSON and gets the field {@code
   * multiplied_number}, {@code number_to_multiply} times {@value #BYTE_BUDGET_MULTIPLY_BY}.
   *
   * PutFile writes the records to {@value #BYTE_BUDGET_OUT_DIR} and the dead letters to {@value
   * #BYTE_BUDGET_DEAD_DIR} in the NiFi container. With {@link WrittenFiles#DELETE} the two DeleteFile steps remove
   * each file at the end of the flow; with {@link WrittenFiles#KEEP} they are not there and the files stay.
   */
  private static List<Processor> byteBudget(
      NiFiClient nifi, String groupId, String groupName, String suffix, WrittenFiles writtenFiles) {
    boolean deleteWritten = writtenFiles == WrittenFiles.DELETE;
    String parameterContext = nifi.createParameterContext(groupName, BYTE_BUDGET_PARAMETERS);
    nifi.setGroupParameterContext(groupId, parameterContext);
    String redis =
        nifi.createControllerService(
            groupId,
            REDIS_POOL,
            "Redis" + suffix,
            Map.of(
                "Redis Mode", "Standalone",
                "Connection String", BYTE_BUDGET_REDIS,
                "Database Index", BYTE_BUDGET_REDIS_DATABASE));
    String budget =
        nifi.createControllerService(
            groupId,
            BUDGET_SERVICE,
            "Budget" + suffix,
            Map.of(
                "Redis Connection Pool", redis,
                "File Budget Limit", "#{file.limit.bytes}",
                "Record Budget Limit", "#{record.limit.bytes}",
                "Record Bytes Multiplier", "#{record.bytes.multiplier}",
                "Lease TTL", "2 hours"));
    String avroReader =
        nifi.createControllerService(
            groupId,
            AVRO_READER,
            "AvroReader" + suffix,
            Map.of());
    // one JSON object per FlowFile (a FlowFile has one record), not an array of one
    String jsonWriter =
        nifi.createControllerService(
            groupId,
            JSON_WRITER,
            "JsonWriter" + suffix,
            Map.of("Output Grouping", "output-oneline"));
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
            "Bucket", byteBudgetBucket(groupName),
            "Region", ObjectStore.REGION,
            "AWS Credentials Provider Service", credentials,
            "Endpoint Override URL", ObjectStore.NIFI_ENDPOINT,
            "Use Path Style Access", "true");
    Map<String, String> service = Map.of("Byte Budget Service", budget);

    Processor list = nifi.createProcessor(groupId, LIST_S3, "ListS3" + suffix, s3, List.of(), "15 sec");
    Processor acquire =
        nifi.createProcessor(
            groupId, ACQUIRE_BUDGET, "Acquire-file" + suffix, service, List.of("failure"), "0 sec");
    Processor fetch =
        nifi.createProcessor(groupId, FETCH_S3, "FetchS3" + suffix, s3, List.of(), "0 sec");
    // the file is in NiFi now: remove it from the bucket. Failure leaves it there and the file carries on.
    Processor delete =
        nifi.createProcessor(groupId, DELETE_S3, "DeleteS3" + suffix, s3, List.of(), "0 sec");
    Processor releaseFile = release(nifi, groupId, "Release-file" + suffix, budget, "file", List.of());
    Processor handoff =
        nifi.createProcessor(
            groupId, HANDOFF_BUDGET, "Handoff" + suffix, service, List.of("failure"), "0 sec");
    Processor split =
        nifi.createProcessor(
            groupId,
            SPLIT_AVRO,
            "SplitAvro" + suffix,
            Map.of("Split Strategy", "Record", "Output Size", "1"),
            List.of(),
            "0 sec");
    Processor releaseBatchFailed = release(nifi, groupId, "Release-batch-split-failed" + suffix, budget, "batch", List.of());
    Processor zeroRecords =
        nifi.createProcessor(
            groupId,
            ROUTE_ON_ATTRIBUTE,
            "ZeroRecords" + suffix,
            Map.of("zero", "${fragment.count:equals(0)}"),
            List.of("unmatched"),
            "0 sec");
    Processor releaseBatchZero = release(nifi, groupId, "Release-batch-zero" + suffix, budget, "batch", List.of("success"));
    Processor nameRecord =
        nifi.createProcessor(
            groupId,
            UPDATE_ATTRIBUTE,
            "NameRecord" + suffix,
            Map.of("filename", "${fragment.identifier}-${fragment.index}.json"),
            List.of("failure"),
            "0 sec");
    Processor convertToJson =
        nifi.createProcessor(
            groupId,
            CONVERT_RECORD,
            "ConvertToJson" + suffix,
            Map.of("Record Reader", avroReader, "Record Writer", jsonWriter),
            List.of(),
            "0 sec");
    Processor multiply =
        nifi.createProcessor(
            groupId,
            JOLT_TRANSFORM_JSON,
            "Multiply" + suffix,
            Map.of(
                "Jolt Transform", "jolt-transform-modify-overwrite",
                "Jolt Specification", BYTE_BUDGET_JOLT_SPEC,
                "Max String Length", BYTE_BUDGET_MAX_STRING_LENGTH),
            List.of(),
            "0 sec");
    Processor simulatedWrite =
        nifi.createProcessor(
            groupId,
            ROUTE_ON_ATTRIBUTE,
            "SimulatedWrite" + suffix,
            Map.of("fail", "${fragment.index:mod(7):equals(6)}"),
            List.of(),
            "0 sec");
    Processor putOut =
        nifi.createProcessor(
            groupId,
            PUT_FILE,
            "PutFile-out" + suffix,
            Map.of("Directory", BYTE_BUDGET_OUT_DIR, "Conflict Resolution Strategy", "replace"),
            List.of(),
            "0 sec");
    Processor releaseOk =
        release(
            nifi, groupId, "Release-record-ok" + suffix, budget, "record", deleteWritten ? List.of() : List.of("success"));
    Processor releaseFailed = release(nifi, groupId, "Release-record-failed" + suffix, budget, "record", List.of());
    Processor deadLetter =
        nifi.createProcessor(
            groupId,
            PUT_FILE,
            "DeadLetter" + suffix,
            Map.of("Directory", BYTE_BUDGET_DEAD_DIR, "Conflict Resolution Strategy", "replace"),
            deleteWritten ? List.of("failure") : List.of("success", "failure"),
            "0 sec");

    // the gates keep their FlowFile at the head of the queue: first in, first out
    Map<String, Object> fifo = Map.of("prioritizers", List.of(FIFO));
    // failure paths never wait for a full queue
    Map<String, Object> noBackPressure =
        Map.of("backPressureObjectThreshold", 0, "backPressureDataSizeThreshold", "0 B");
    Map<String, Object> plain = Map.of();
    nifi.connect(groupId, list, acquire, List.of("success"), fifo);
    nifi.connect(groupId, acquire, fetch, List.of("success"), plain);
    nifi.connect(groupId, fetch, delete, List.of("success"), plain);
    nifi.connect(groupId, delete, handoff, List.of("success", "failure"), fifo);
    nifi.connect(groupId, fetch, releaseFile, List.of("failure"), noBackPressure);
    nifi.connect(groupId, releaseFile, deadLetter, List.of("success"), noBackPressure);
    nifi.connect(groupId, handoff, split, List.of("success"), plain);
    nifi.connect(groupId, split, releaseBatchFailed, List.of("failure"), noBackPressure);
    nifi.connect(groupId, releaseBatchFailed, deadLetter, List.of("success"), noBackPressure);
    nifi.connect(groupId, split, zeroRecords, List.of("original"), plain);
    nifi.connect(groupId, zeroRecords, releaseBatchZero, List.of("zero"), plain);
    nifi.connect(groupId, split, nameRecord, List.of("split"), plain);
    nifi.connect(groupId, nameRecord, convertToJson, List.of("success"), plain);
    nifi.connect(groupId, convertToJson, multiply, List.of("success"), plain);
    nifi.connect(groupId, convertToJson, releaseFailed, List.of("failure"), noBackPressure);
    nifi.connect(groupId, multiply, simulatedWrite, List.of("success"), plain);
    nifi.connect(groupId, multiply, releaseFailed, List.of("failure"), noBackPressure);
    nifi.connect(groupId, simulatedWrite, putOut, List.of("unmatched"), plain);
    nifi.connect(groupId, simulatedWrite, releaseFailed, List.of("fail"), noBackPressure);
    nifi.connect(groupId, putOut, releaseOk, List.of("success"), plain);
    nifi.connect(groupId, putOut, releaseFailed, List.of("failure"), noBackPressure);
    nifi.connect(groupId, releaseFailed, deadLetter, List.of("success"), noBackPressure);

    // main path in the top row, left to right; what leaves it because of a failure goes down
    place(nifi, list, 0, 0);
    place(nifi, acquire, 1, 0);
    place(nifi, fetch, 2, 0);
    place(nifi, delete, 3, 0);
    place(nifi, handoff, 4, 0);
    place(nifi, split, 5, 0);
    place(nifi, nameRecord, 6, 0);
    place(nifi, convertToJson, 7, 0);
    place(nifi, multiply, 8, 0);
    place(nifi, simulatedWrite, 9, 0);
    place(nifi, putOut, 10, 0);
    place(nifi, releaseOk, 11, 0);
    // failures: fetch, split, and the record steps (convert, multiply, write) each release and go down
    place(nifi, releaseFile, 2, 1);
    place(nifi, releaseBatchFailed, 5, 1);
    place(nifi, zeroRecords, 6, 1);
    place(nifi, releaseBatchZero, 7, 1);
    place(nifi, releaseFailed, 8.5, 1);
    place(nifi, deadLetter, 6, 2);
    List<Processor> processors =
        new ArrayList<>(
            List.of(
                list,
                acquire,
                fetch,
                delete,
                releaseFile,
                handoff,
                split,
                releaseBatchFailed,
                zeroRecords,
                releaseBatchZero,
                nameRecord,
                convertToJson,
                multiply,
                simulatedWrite,
                putOut,
                releaseOk,
                releaseFailed,
                deadLetter));
    if (deleteWritten) {
      Processor deleteOut = deleteFile(nifi, groupId, "DeleteFile-out" + suffix, BYTE_BUDGET_OUT_DIR);
      Processor deleteDead = deleteFile(nifi, groupId, "DeleteFile-dead" + suffix, BYTE_BUDGET_DEAD_DIR);
      nifi.connect(groupId, releaseOk, deleteOut, List.of("success"), plain);
      nifi.connect(groupId, deadLetter, deleteDead, List.of("success"), noBackPressure);
      place(nifi, deleteOut, 12, 0);
      place(nifi, deleteDead, 7, 2);
      processors.add(deleteOut);
      processors.add(deleteDead);
    }
    return processors;
  }

  /**
   * DeleteFile for the file that PutFile wrote to this directory (the FlowFile's {@code filename}). The directory is
   * an expression because DeleteFile checks that a plain path exists when the flow is validated, and PutFile only
   * creates it with the first file. A failed delete leaves the file and is logged; the record is done either way.
   */
  private static Processor deleteFile(NiFiClient nifi, String groupId, String name, String directory) {
    return nifi.createProcessor(
        groupId,
        DELETE_FILE,
        name,
        Map.of("Directory Path", "${literal('" + directory + "')}"),
        List.of("success", "not found", "failure"),
        "0 sec");
  }

  /**
   * Canvas distance between columns and rows of the byte-budget flow. A processor is 352 x 128 pixels and the
   * label of a connection (relationship, queue) is about 240 pixels wide, so the columns are far enough apart
   * that the labels of the connections in the top row do not cover the processors.
   */
  private static final int COLUMN_WIDTH = 620;

  private static final int ROW_HEIGHT = 260;

  private static void place(NiFiClient nifi, Processor processor, double column, int row) {
    nifi.setProcessorPosition(processor.id(), column * COLUMN_WIDTH, row * ROW_HEIGHT);
  }

  private static Processor release(
      NiFiClient nifi,
      String groupId,
      String name,
      String budgetService,
      String mode,
      List<String> autoTerminate) {
    return nifi.createProcessor(
        groupId,
        RELEASE_BUDGET,
        name,
        Map.of("Byte Budget Service", budgetService, "Mode", mode),
        autoTerminate,
        "0 sec");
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
      if (!runsOnDemand(flow, processor)) {
        nifi.setProcessorState(processor.id(), "RUNNING");
      }
    }
  }

  /** The entry processors that {@link #send} runs once per message; the byte-budget flow's ListS3 is not one. */
  private static boolean runsOnDemand(Flow flow, Processor processor) {
    if (flow.name().equals("byte-budget")) {
      return false;
    }
    return processor.type().equals(GENERATE)
        || processor.type().equals(LIST_FILE)
        || processor.type().equals(LIST_S3);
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
    if (flow.name().equals("byte-budget")) {
      sendBudgetFiles(flow, count, objectStore);
      return traceIds;
    }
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

  /**
   * Stores {@code count} Avro files, an empty one and a corrupt one in the bucket of the byte-budget flow;
   * its ListS3 picks them up.
   */
  static List<ByteBudgetData.Sample> sendBudgetFiles(Flow flow, int count, ObjectStore objectStore) {
    List<ByteBudgetData.Sample> samples =
        ByteBudgetData.samples(count, HexFormat.of().formatHex(randomBytes(4)));
    sendBudgetFiles(flow, samples, objectStore);
    return samples;
  }

  /** Stores these files in the bucket of the byte-budget flow; its ListS3 picks them up. */
  static void sendBudgetFiles(Flow flow, List<ByteBudgetData.Sample> samples, ObjectStore objectStore) {
    String bucket = byteBudgetBucket(flow.groupName());
    for (ByteBudgetData.Sample sample : samples) {
      objectStore.putBytes(bucket, sample.key(), sample.content());
    }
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
