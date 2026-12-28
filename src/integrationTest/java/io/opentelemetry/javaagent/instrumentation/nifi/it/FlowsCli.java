package io.opentelemetry.javaagent.instrumentation.nifi.it;

import io.opentelemetry.javaagent.instrumentation.nifi.it.Flows.Flow;
import java.net.URI;
import java.util.List;
import java.util.Optional;

/**
 * Command line access to the test flows on a running docker/compose.yml stack. Run it through
 * {@code scripts/nifi-flows}.
 */
public final class FlowsCli {
  private static final String USAGE =
      """
      Usage: scripts/nifi-flows <command> [flow] [options]

      Commands:
        list                   show the flows and whether they exist in NiFi
        provision <flow|all>   create the flow and start it
        send <flow> [-n N]     send N messages (default 1) into the flow
        start <flow>           start the flow's processors again (after stop)
        stop <flow>            stop the flow
        delete <flow|all>      stop the flow, drop its queued data and remove it

      Flows:
        chain        GenerateFlowFile -> UpdateAttribute -> LogAttribute
        no-otel      like chain, the UpdateAttribute has NoOTEL in its name (no span for it)
        split        GenerateFlowFile -> SplitText -> LogAttribute (SplitText uses span links)
        listen-http  ListenHTTP -> LogAttribute; `send` POSTs with a new traceparent header
        external     ListFile -> LogAttribute (ListFile is in external-propagation-processors: it joins the trace of the
                     REST call that runs it)
        s3           ListS3 -> FetchS3Object -> ContinueTraceFromAttributes -> LogAttribute; `send` stores
                     N objects (with traceparent/tracestate user metadata) in the object store, then lists
                     them once
        kafka-consume        ConsumeKafka -> LogAttribute; `send` publishes N records (each with its own
                             traceparent/tracestate headers) to the topic "topic"
        kafka-consume-batch  like kafka-consume, but ConsumeKafka writes the records of a poll into one flow file
        kafka-publish        GenerateFlowFile -> PublishKafka -> LogAttribute; `send` runs the generator;
                             read the topic "topic" to see the headers of the records
        kafka-publish-no-otel  like kafka-publish, the PublishKafka has NoOTEL in its name (no span for it)

      Flows that start with GenerateFlowFile, ListFile or ListS3 only produce data when you `send`.

      Environment (defaults match docker/compose.yml):
        NIFI_URL=http://localhost:8080  LISTEN_HTTP_URL=http://localhost:8081
        GRAFANA_URL=http://localhost:3000  S3_URL=http://localhost:9000  KAFKA_BOOTSTRAP=localhost:9094
      """;

  private FlowsCli() {}

  public static void main(String[] args) {
    if (args.length == 0 || args[0].equals("help") || args[0].equals("--help")) {
      System.out.print(USAGE);
      return;
    }
    NiFiClient nifi = new NiFiClient(URI.create(env("NIFI_URL", "http://localhost:8080")));
    URI listenHttp = URI.create(env("LISTEN_HTTP_URL", "http://localhost:8081"));
    String grafana = env("GRAFANA_URL", "http://localhost:3000");
    if (!nifi.isUp()) {
      fail("NiFi is not answering at " + env("NIFI_URL", "http://localhost:8080")
          + ". Start it with: docker compose -f docker/compose.yml up -d");
    }
    String command = args[0];
    try {
      switch (command) {
        case "list" -> {
          for (String name : Flows.NAMES) {
            System.out.printf("%-20s %s%n", name, Flows.find(nifi, name, "").isPresent() ? "provisioned" : "-");
          }
        }
        case "provision" -> {
          for (String name : flowNames(args)) {
            if (Flows.find(nifi, name, "").isPresent()) {
              System.out.println(name + " is already provisioned");
              continue;
            }
            Flow flow = Flows.provision(nifi, name, "");
            System.out.println("Provisioned " + name + " (process group " + flow.groupId() + ")");
            System.out.println("  Grafana Explore (Tempo, TraceQL): "
                + "{ span.nifi.processgroup.name = \"" + flow.groupName() + "\" }  at " + grafana + "/explore");
          }
        }
        case "send" -> {
          Flow flow = existing(nifi, flowName(args));
          int count = count(args);
          List<String> traceIds;
          try (ObjectStore objectStore = new ObjectStore(URI.create(env("S3_URL", "http://localhost:9000")));
              KafkaBroker kafka = new KafkaBroker(env("KAFKA_BOOTSTRAP", "localhost:9094"))) {
            traceIds = Flows.send(nifi, flow, count, listenHttp, objectStore, kafka);
          }
          System.out.println("Sent " + count + " message(s) to " + flow.name());
          traceIds.forEach(id -> System.out.println("  trace id " + id));
        }
        case "start" -> Flows.start(nifi, existing(nifi, flowName(args)));
        case "stop" -> Flows.stop(nifi, existing(nifi, flowName(args)));
        case "delete" -> {
          for (String name : flowNames(args)) {
            Optional<Flow> flow = Flows.find(nifi, name, "");
            if (flow.isPresent()) {
              nifi.deleteGroup(flow.get().groupId());
              System.out.println("Deleted " + name);
            }
          }
        }
        default -> fail("Unknown command '" + command + "'\n\n" + USAGE);
      }
    } catch (IllegalArgumentException | IllegalStateException e) {
      fail(e.getMessage());
    }
  }

  private static Flow existing(NiFiClient nifi, String name) {
    return Flows.find(nifi, name, "")
        .orElseThrow(() -> new IllegalStateException(
            "Flow '" + name + "' does not exist. Create it with: scripts/nifi-flows provision " + name));
  }

  private static String flowName(String[] args) {
    if (args.length < 2) {
      throw new IllegalArgumentException("Missing flow name. Flows: " + Flows.NAMES);
    }
    return args[1];
  }

  private static List<String> flowNames(String[] args) {
    String name = flowName(args);
    return name.equals("all") ? Flows.NAMES : List.of(name);
  }

  private static int count(String[] args) {
    for (int i = 2; i < args.length - 1; i++) {
      if (args[i].equals("-n")) {
        return Integer.parseInt(args[i + 1]);
      }
    }
    return 1;
  }

  private static String env(String name, String defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? defaultValue : value;
  }

  private static void fail(String message) {
    System.err.println(message);
    System.exit(1);
  }
}
