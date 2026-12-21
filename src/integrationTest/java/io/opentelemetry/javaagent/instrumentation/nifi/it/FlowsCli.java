package io.opentelemetry.javaagent.instrumentation.nifi.it;

import io.opentelemetry.javaagent.instrumentation.nifi.it.Flows.Flow;
import java.net.URI;
import java.time.Duration;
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
        generate byte-budget [--duration 1h] [--rate 40] [--records 1-36] [--record-size 1KB-200MB]
                             [--tail 0.8] [--odd-every 25] [--seed N]
                               keep sending Avro files that look like the production ones to the byte-budget flow,
                               for a demo: one file every 60/rate seconds until the duration is over (90s, 30m,
                               2h, 1h30m) or Ctrl-C. --rate is files per minute. Each file gets a random number of
                               records in the --records range; each record a random size in the --record-size range,
                               mostly small: a record is larger than x with a probability of about (min/x)^tail, so
                               a smaller --tail gives more large records (0.8: 1 in 250 above 1 MB, 1 in 10,000
                               above 100 MB). --odd-every makes every Nth file empty or corrupt in turn (0: never).
                               --seed repeats a run. Prints progress and the bytes in flight every 30 s, and a line
                               for each file with a record of 10 MB or more.
        diagnostics [--interval 5] [--duration 1h]
                               print NiFi's heap and garbage collection (from the system diagnostics of the NiFi API)
                               every --interval seconds, next to the bytes in flight, until Ctrl-C or the duration
        start <flow>           start the flow's processors again (after stop)
        stop <flow>            stop the flow
        delete <flow|all>      stop the flow, drop its queued data and remove it
        verify [script|flow]   run the checks of the byte-budget flow (docs/byte-budget-flow-control.md): `script` checks
                               the Lua scripts in Redis database 2, `flow` runs the flow with test data and settings in
                               NiFi and watches the ledger in Redis database 1 (it stops and starts the Redis container);
                               without an argument both. Needs the stack to be up and no byte-budget flow provisioned.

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
        byte-budget  ListS3 -> gate -> FetchS3Object -> handoff -> SplitAvro -> per-record steps -> releases, with the
                     file and record byte budgets in Redis (docs/byte-budget-flow-control.md); ListS3 runs
                     continuously; `send` stores N Avro files (200 to 400 records of about 1 KB each), one empty and
                     one corrupt file in its bucket for ListS3 to pick up. Records are written to /tmp/byte-budget/out
                     and failed ones to /tmp/byte-budget/dead in the NiFi container; each file is deleted again at the
                     end of the flow

      Flows that start with GenerateFlowFile, ListFile or ListS3 only produce data when you `send`, except the
      byte-budget flow, which lists its bucket all the time.

      Environment (defaults match docker/compose.yml):
        NIFI_URL=http://localhost:8080  LISTEN_HTTP_URL=http://localhost:8081
        GRAFANA_URL=http://localhost:3000  S3_URL=http://localhost:9000  KAFKA_BOOTSTRAP=localhost:9094
        REDIS_HOST=localhost  REDIS_PORT=6379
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
            Flow flow;
            if (name.equals("byte-budget")) {
              try (ObjectStore objectStore = new ObjectStore(URI.create(env("S3_URL", "http://localhost:9000")))) {
                flow = Flows.provisionByteBudget(nifi, "", objectStore, Flows.WrittenFiles.DELETE);
              }
            } else {
              flow = Flows.provision(nifi, name, "");
            }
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
        case "generate" -> {
          if (!flowName(args).equals("byte-budget")) {
            throw new IllegalArgumentException("generate works for the byte-budget flow only");
          }
          Flow flow = existing(nifi, "byte-budget");
          int[] records = ByteBudgetLoad.parseRecords(option(args, "--records", "1-36"));
          long[] recordSizes = ByteBudgetLoad.parseRecordSizes(option(args, "--record-size", "1KB-200MB"));
          String seed = option(args, "--seed", null);
          ByteBudgetLoad.Settings settings =
              new ByteBudgetLoad.Settings(
                  ByteBudgetLoad.parseDuration(option(args, "--duration", "1h")),
                  number(option(args, "--rate", "40"), "--rate"),
                  new DemoData.Profile(
                      records[0],
                      records[1],
                      recordSizes[0],
                      recordSizes[1],
                      number(option(args, "--tail", "0.8"), "--tail")),
                  (int) number(option(args, "--odd-every", "25"), "--odd-every"),
                  seed == null ? null : Long.valueOf(seed));
          try (ObjectStore objectStore = new ObjectStore(URI.create(env("S3_URL", "http://localhost:9000")))) {
            new ByteBudgetLoad(
                    flow,
                    objectStore,
                    env("REDIS_HOST", "localhost"),
                    Integer.parseInt(env("REDIS_PORT", "6379")))
                .run(settings);
          }
        }
        case "diagnostics" -> {
          String duration = option(args, "--duration", null);
          new DiagnosticsWatch(nifi, env("REDIS_HOST", "localhost"), Integer.parseInt(env("REDIS_PORT", "6379")))
              .run(
                  Duration.ofSeconds((long) number(option(args, "--interval", "5"), "--interval")),
                  duration == null ? null : ByteBudgetLoad.parseDuration(duration));
        }
        case "verify" -> {
          String what = args.length > 1 ? args[1] : "all";
          if (!verify(nifi, what)) {
            System.exit(1);
          }
        }
        case "start" -> Flows.start(nifi, existing(nifi, flowName(args)));
        case "stop" -> Flows.stop(nifi, existing(nifi, flowName(args)));
        case "delete" -> {
          for (String name : flowNames(args)) {
            Optional<Flow> flow = Flows.find(nifi, name, "");
            if (flow.isPresent()) {
              nifi.deleteGroup(flow.get().groupId());
              nifi.deleteParameterContext(flow.get().groupName());
              deleteBudgetBucket(flow.get().groupName());
              System.out.println("Deleted " + name);
            } else {
              // an exact group name, for example one that a stopped `verify` left behind
              Optional<String> groupId = nifi.findChildGroup(nifi.rootGroupId(), name);
              if (groupId.isPresent()) {
                nifi.deleteGroup(groupId.get());
                nifi.deleteParameterContext(name);
                deleteBudgetBucket(name);
                System.out.println("Deleted " + name);
              }
            }
          }
        }
        default -> fail("Unknown command '" + command + "'\n\n" + USAGE);
      }
    } catch (IllegalArgumentException | IllegalStateException e) {
      fail(e.getMessage());
    }
  }

  /** The bucket of a byte-budget flow, with its files (nothing happens if the flow has none). */
  private static void deleteBudgetBucket(String groupName) {
    if (groupName.startsWith("byte-budget")) {
      try (ObjectStore objectStore = new ObjectStore(URI.create(env("S3_URL", "http://localhost:9000")))) {
        objectStore.deleteBucketWithObjects(Flows.byteBudgetBucket(groupName));
      }
    }
  }

  private static boolean verify(NiFiClient nifi, String what) {
    String redisHost = env("REDIS_HOST", "localhost");
    int redisPort = Integer.parseInt(env("REDIS_PORT", "6379"));
    boolean ok = true;
    if (what.equals("all") || what.equals("script")) {
      try (ByteBudgetScriptChecks scripts = new ByteBudgetScriptChecks(redisHost, redisPort)) {
        ok &= runAll("script", scripts.checks());
      }
    }
    if (what.equals("all") || what.equals("flow")) {
      try (ObjectStore objectStore = new ObjectStore(URI.create(env("S3_URL", "http://localhost:9000")))) {
        ByteBudgetChecks flow =
            new ByteBudgetChecks(
                nifi, objectStore, redisHost, redisPort, dockerComposeRedis(), dockerComposeOutputFiles());
        ok &= runAll("flow", flow.scenarios());
      }
    }
    System.out.println(ok ? "All checks passed" : "Some checks FAILED");
    return ok;
  }

  private static boolean runAll(String kind, java.util.Map<String, Runnable> checks) {
    boolean ok = true;
    for (var check : checks.entrySet()) {
      long start = System.nanoTime();
      try {
        check.getValue().run();
        System.out.printf("PASS %s: %s (%d s)%n", kind, check.getKey(), (System.nanoTime() - start) / 1_000_000_000);
      } catch (RuntimeException | AssertionError e) {
        ok = false;
        System.out.printf("FAIL %s: %s%n%s%n", kind, check.getKey(), e);
      }
    }
    return ok;
  }

  /** Reads and clears the files the byte-budget flow writes in the nifi service of docker/compose.yml. */
  private static ByteBudgetChecks.OutputFiles dockerComposeOutputFiles() {
    return new ByteBudgetChecks.OutputFiles() {
      @Override
      public void clear(String directory) {
        exec("rm -f " + directory + "/*");
      }

      @Override
      public java.util.Map<String, String> read(String directory) {
        return ByteBudgetChecks.parseFiles(exec("cd " + directory + " && " + ByteBudgetChecks.PRINT_FILES));
      }

      private String exec(String script) {
        try {
          Process process =
              new ProcessBuilder("docker", "compose", "-f", "docker/compose.yml", "exec", "-T", "nifi", "sh", "-c", script)
                  .redirectError(ProcessBuilder.Redirect.INHERIT)
                  .start();
          String output = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
          if (process.waitFor() != 0) {
            throw new IllegalStateException("'" + script + "' failed in the nifi service");
          }
          return output;
        } catch (java.io.IOException e) {
          throw new IllegalStateException(e);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    };
  }

  /** Stops and starts the redis service of docker/compose.yml with docker compose. */
  private static ByteBudgetChecks.RedisControl dockerComposeRedis() {
    return new ByteBudgetChecks.RedisControl() {
      @Override
      public void stop() {
        compose("stop");
      }

      @Override
      public void start() {
        compose("start");
      }

      private void compose(String command) {
        try {
          Process process =
              new ProcessBuilder("docker", "compose", "-f", "docker/compose.yml", command, "redis")
                  .inheritIO()
                  .start();
          if (process.waitFor() != 0) {
            throw new IllegalStateException("docker compose " + command + " redis failed");
          }
        } catch (java.io.IOException e) {
          throw new IllegalStateException(e);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    };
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

  /** The value after {@code name} among the arguments after the command, or the default. */
  private static String option(String[] args, String name, String defaultValue) {
    for (int i = 1; i < args.length; i++) {
      if (args[i].equals(name)) {
        if (i + 1 >= args.length) {
          throw new IllegalArgumentException(name + " needs a value");
        }
        return args[i + 1];
      }
    }
    return defaultValue;
  }

  private static double number(String text, String name) {
    try {
      return Double.parseDouble(text);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(name + " needs a number, not '" + text + "'");
    }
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
