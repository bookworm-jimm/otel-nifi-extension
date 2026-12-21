package io.opentelemetry.javaagent.instrumentation.nifi.it;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.opentelemetry.javaagent.instrumentation.nifi.it.ByteBudgetData.Kind;
import io.opentelemetry.javaagent.instrumentation.nifi.it.ByteBudgetData.Sample;
import io.opentelemetry.javaagent.instrumentation.nifi.it.Flows.Flow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import redis.clients.jedis.Jedis;

/**
 * Runs the {@code byte-budget} flow against a running docker/compose.yml stack with different data and
 * settings, watches the ledger in Redis while it runs, and checks what the design promises
 * (docs/byte-budget-flow-control.md):
 *
 * <ul>
 *   <li>the file and record budgets are never exceeded by more than the one file that was admitted
 *       while they still had room, and they do fill up (the gates hold files back)
 *   <li>every record, failed or not, ends in the output or the dead letter directory, and the
 *       corrupt file in the dead letter directory; the empty file produces nothing. The flow deletes each written
 *       file at its end, so both directories are empty afterwards
 *   <li>the records that are written are JSON with {@code multiplied_number}, {@code number_to_multiply}
 *       times {@link Flows#BYTE_BUDGET_MULTIPLY_BY}
 *   <li>when the flow is idle both budgets are back to zero with no lease or batch left
 *   <li>a changed parameter (limit, multiplier) applies after NiFi restarts the components, without
 *       losing work
 *   <li>when Redis is down nothing is released and nothing is lost; the flow finishes once Redis is back
 * </ul>
 */
final class ByteBudgetChecks {
  /** What the parameters of the flow start with, as bytes ("1 MB" is 1024 x 1024). */
  static final long LIMIT = 1024 * 1024;

  private static final int DATABASE = Integer.parseInt(Flows.BYTE_BUDGET_REDIS_DATABASE);
  private static final String FILE_INFLIGHT = "{budget}:file:inflight";
  private static final String FILE_LEASES = "{budget}:file:leases";
  private static final String RECORD_INFLIGHT = "{budget}:record:inflight";
  private static final String RECORD_LEASES = "{budget}:record:leases";
  private static final String RECORD_BATCHES = "{budget}:record:batches";

  /** Stops and starts the Redis of the stack. */
  interface RedisControl {
    void stop();

    void start();
  }

  /** Reads and clears the files the flow writes in the NiFi container. */
  interface OutputFiles {
    /** Deletes the files in this directory of the NiFi container. */
    void clear(String directory);

    /** The content of each file in this directory of the NiFi container, by file name. */
    Map<String, String> read(String directory);
  }

  /** Shell commands that print each file of the current directory as its name, a tab, its content and a newline. */
  static final String PRINT_FILES =
      "for f in *; do [ -f \"$f\" ] || continue; printf '%s\\t' \"$f\"; cat \"$f\"; echo; done";

  /** The files {@link #PRINT_FILES} printed, by file name. */
  static Map<String, String> parseFiles(String printed) {
    Map<String, String> files = new LinkedHashMap<>();
    for (String line : printed.split("\n")) {
      int tab = line.indexOf('\t');
      if (tab > 0) {
        files.put(line.substring(0, tab), line.substring(tab + 1));
      }
    }
    return files;
  }

  private static final ObjectMapper JSON = new ObjectMapper();

  private final NiFiClient nifi;
  private final ObjectStore objectStore;
  private final String redisHost;
  private final int redisPort;
  private final RedisControl redisControl;
  private final OutputFiles outputFiles;

  ByteBudgetChecks(
      NiFiClient nifi,
      ObjectStore objectStore,
      String redisHost,
      int redisPort,
      RedisControl redisControl,
      OutputFiles outputFiles) {
    this.nifi = nifi;
    this.objectStore = objectStore;
    this.redisHost = redisHost;
    this.redisPort = redisPort;
    this.redisControl = redisControl;
    this.outputFiles = outputFiles;
  }

  /** The scenarios by name, to run one after the other. */
  Map<String, Runnable> scenarios() {
    Map<String, Runnable> scenarios = new LinkedHashMap<>();
    scenarios.put("budgets hold files back and everything is released", scenario(this::budgetsHoldFilesBackAndEverythingIsReleased));
    scenarios.put("records are converted to JSON and multiplied before they are released", scenario(this::recordsAreConvertedAndMultiplied));
    scenarios.put("a file larger than the limit runs and is released", scenario(this::oversizedFileRunsAndIsReleased));
    scenarios.put("a changed limit parameter applies and no work is lost", scenario(this::changedLimitApplies));
    scenarios.put("a changed multiplier parameter scales the charge", scenario(this::changedMultiplierScalesTheCharge));
    scenarios.put("with Redis down nothing is released or lost, the flow finishes when it is back", scenario(this::redisOutage));
    return scenarios;
  }

  /** The scenario, and the removal of its flow afterwards (the flow is needed until the assertions are done). */
  private Runnable scenario(Runnable body) {
    return () -> {
      try {
        body.run();
      } finally {
        cleanUp();
      }
    };
  }

  private void budgetsHoldFilesBackAndEverythingIsReleased() {
    List<Sample> samples = ByteBudgetData.samples(8, batch());
    outputFiles.clear(Flows.BYTE_BUDGET_OUT_DIR);
    outputFiles.clear(Flows.BYTE_BUDGET_DEAD_DIR);
    Run run = execute("bound", samples, Map.of(), () -> {});

    long largest = largestNormal(samples);
    assertThat(run.peaks.recordInflight()).as("record budget peak").isLessThanOrEqualTo(LIMIT + largest);
    assertThat(run.peaks.fileInflight()).as("file budget peak").isLessThanOrEqualTo(LIMIT + largest);
    // the gates admit until the budget is used up, so it does get used up
    assertThat(run.peaks.recordInflight()).as("record budget peak").isGreaterThanOrEqualTo(LIMIT);
    // 8 files of 200 to 400 KB do not fit into 1 MB at once
    assertThat(run.peaks.batches()).as("files in the record budget at once").isLessThan(8);
    run.assertCompleteAndReleased(samples);
    // the flow wrote records and dead letters and deleted each one at its end
    assertThat(outputFiles.read(Flows.BYTE_BUDGET_OUT_DIR)).as("files left in the output directory").isEmpty();
    assertThat(outputFiles.read(Flows.BYTE_BUDGET_DEAD_DIR)).as("files left in the dead letter directory").isEmpty();
  }

  private void recordsAreConvertedAndMultiplied() {
    Sample file = ByteBudgetData.normal("json-" + batch() + ".avro", 300, 5);
    List<Sample> samples = List.of(file);
    outputFiles.clear(Flows.BYTE_BUDGET_OUT_DIR);
    // the flow keeps what it writes, so it can be read here
    Run run = execute("json", samples, Map.of(), Flows.WrittenFiles.KEEP, flow -> {});

    run.assertCompleteAndReleased(samples);
    // every record went through both steps, the failing ones too (they fail in the write step after them)
    assertThat(nifi.flowFilesIn(run.flow.groupId(), "ConvertToJson" + run.suffix)).as("converted").isEqualTo(file.records());
    assertThat(nifi.flowFilesIn(run.flow.groupId(), "Multiply" + run.suffix)).as("multiplied").isEqualTo(file.records());

    Map<String, String> written = outputFiles.read(Flows.BYTE_BUDGET_OUT_DIR);
    outputFiles.clear(Flows.BYTE_BUDGET_OUT_DIR);
    outputFiles.clear(Flows.BYTE_BUDGET_DEAD_DIR);
    Set<Long> expectedIds = new TreeSet<>();
    for (long id = 0; id < file.records(); id++) {
      if (id % 7 != 6) {
        expectedIds.add(id);
      }
    }
    Set<Long> writtenIds = new TreeSet<>();
    written.forEach(
        (name, content) -> {
          assertThat(name).as("file name").endsWith(".json");
          JsonNode record = readJson(name, content);
          assertThat(record.fieldNames()).toIterable().as(name).containsExactlyInAnyOrder("id", "number_to_multiply", "payload", "multiplied_number");
          long id = record.get("id").asLong();
          long number = record.get("number_to_multiply").asLong();
          assertThat(number).as("number_to_multiply of record %d", id).isEqualTo(id + 1);
          assertThat(record.get("multiplied_number").isIntegralNumber()).as("multiplied_number is a number").isTrue();
          assertThat(record.get("multiplied_number").asLong())
              .as("multiplied_number of record %d", id)
              .isEqualTo(number * Flows.BYTE_BUDGET_MULTIPLY_BY);
          writtenIds.add(id);
        });
    assertThat(written).as("files written").hasSize(expectedIds.size());
    assertThat(writtenIds).as("records written").isEqualTo(expectedIds);
  }

  private static JsonNode readJson(String name, String content) {
    try {
      return JSON.readTree(content);
    } catch (java.io.IOException e) {
      throw new AssertionError(name + " is not JSON: " + content, e);
    }
  }

  private void oversizedFileRunsAndIsReleased() {
    List<Sample> samples = new ArrayList<>();
    samples.add(ByteBudgetData.normal("a-small-" + batch() + ".avro", 200, 1));
    Sample big = ByteBudgetData.normal("b-big-" + batch() + ".avro", 3000, 2);
    samples.add(big);
    samples.add(ByteBudgetData.normal("c-small-" + batch() + ".avro", 300, 3));
    samples.addAll(ByteBudgetData.oddFiles(batch()));
    Run run = execute("oversized", samples, Map.of(), () -> {});

    assertThat(big.content().length).isGreaterThan((int) LIMIT);
    // admitted although it is larger than the budget, and charged whole
    assertThat(run.peaks.recordInflight()).isGreaterThanOrEqualTo(big.content().length);
    assertThat(run.peaks.recordInflight()).isLessThanOrEqualTo(LIMIT + big.content().length);
    run.assertCompleteAndReleased(samples);
  }

  private void changedLimitApplies() {
    List<Sample> samples = ByteBudgetData.samples(4, batch());
    Run run = execute("limit", samples, Map.of("record.limit.bytes", "100 KB"), () -> {});

    // 100 KB is less than any one file. The next file gets in once the one before has released more than half of
    // its charge (inflight below the limit), so two at the most, and never the 4 files at once.
    assertThat(run.peaks.batches()).as("files in the record budget at once").isLessThanOrEqualTo(2);
    assertThat(run.peaks.recordInflight()).isLessThanOrEqualTo(100 * 1024 + largestNormal(samples));
    run.assertCompleteAndReleased(samples);
  }

  private void changedMultiplierScalesTheCharge() {
    Sample file = ByteBudgetData.normal("one-" + batch() + ".avro", 300, 7);
    List<Sample> samples = new ArrayList<>(List.of(file));
    Run run = execute("multiplier", samples, Map.of("record.bytes.multiplier", "2.0"), () -> {});

    long size = file.content().length;
    // the batch is charged 2 x the file size (the sampler may see it after the first share was released)
    assertThat(run.peaks.recordInflight()).isLessThanOrEqualTo(2 * size);
    assertThat(run.peaks.recordInflight()).isGreaterThan(size * 3 / 2);
    run.assertCompleteAndReleased(samples);
  }

  private void redisOutage() {
    List<Sample> samples = ByteBudgetData.samples(6, batch());
    long[] releasesDuringOutage = new long[2];
    Run run =
        execute(
            "outage",
            samples,
            Map.of(),
            Flows.WrittenFiles.DELETE,
            flow -> {
              String suffix = flow.groupName().substring("byte-budget".length());
              String releaseOk = "Release-record-ok" + suffix;
              await("records are being written", Duration.ofSeconds(60), () -> nifi.flowFilesIn(flow.groupId(), "PutFile-out" + suffix) >= 100);
              redisControl.stop();
              try {
                NiFiClient.sleep(4_000);
                releasesDuringOutage[0] = nifi.flowFilesOut(flow.groupId(), releaseOk);
                NiFiClient.sleep(6_000);
                releasesDuringOutage[1] = nifi.flowFilesOut(flow.groupId(), releaseOk);
                assertThat(nifi.queuedFlowFiles(flow.groupId())).as("work waits in the queues").isGreaterThan(0);
              } finally {
                redisControl.start();
              }
            });
    assertThat(releasesDuringOutage[1]).as("releases while Redis was down").isEqualTo(releasesDuringOutage[0]);
    run.assertCompleteAndReleased(samples);
  }

  // ---------------------------------------------------------------------------------------------

  /** What a run produced. */
  private final class Run {
    final Peaks peaks;
    final Flow flow;
    final String suffix;

    Run(Peaks peaks, Flow flow, String suffix) {
      this.peaks = peaks;
      this.flow = flow;
      this.suffix = suffix;
    }

    /**
     * Every record is in the output or the dead letter directory, the files were deleted from the bucket after the
     * fetch, and the ledger is back to zero.
     */
    void assertCompleteAndReleased(List<Sample> samples) {
      long records = 0;
      long failing = 0;
      long corrupt = 0;
      for (Sample sample : samples) {
        records += sample.records();
        failing += sample.failingRecords();
        if (sample.kind() == Kind.CORRUPT) {
          corrupt++;
        }
      }
      assertThat(nifi.flowFilesIn(flow.groupId(), "PutFile-out" + suffix)).as("records written").isEqualTo(records - failing);
      assertThat(nifi.flowFilesIn(flow.groupId(), "DeadLetter" + suffix)).as("dead letters").isEqualTo(failing + corrupt);
      assertThat(nifi.queuedFlowFiles(flow.groupId())).as("queued FlowFiles").isZero();
      assertThat(objectStore.objectCount(Flows.byteBudgetBucket(flow.groupName()))).as("objects left in the bucket").isZero();
      assertThat(peaks.minInflight()).as("lowest inflight ever seen").isGreaterThanOrEqualTo(0);
      try (Jedis redis = redis()) {
        assertThat(number(redis.get(FILE_INFLIGHT))).as("file inflight").isZero();
        assertThat(number(redis.get(RECORD_INFLIGHT))).as("record inflight").isZero();
        assertThat(redis.zcard(FILE_LEASES)).as("file leases").isZero();
        assertThat(redis.zcard(RECORD_LEASES)).as("record leases").isZero();
        assertThat(redis.hlen(RECORD_BATCHES)).as("record batches").isZero();
      }
    }
  }

  /** {@link #execute(String, List, Map, Flows.WrittenFiles, java.util.function.Consumer)} for the flow of the demo. */
  private Run execute(String label, List<Sample> samples, Map<String, String> parameters, Runnable during) {
    return execute(label, samples, parameters, Flows.WrittenFiles.DELETE, flow -> during.run());
  }

  /**
   * Provisions the flow, applies the parameters, sends the files, runs {@code during}, waits until the flow has
   * handled everything and returns what the ledger did meanwhile. The flow is removed again.
   */
  private Run execute(
      String label,
      List<Sample> samples,
      Map<String, String> parameters,
      Flows.WrittenFiles writtenFiles,
      java.util.function.Consumer<Flow> during) {
    String suffix = "-" + label + "-" + UUID.randomUUID().toString().substring(0, 4);
    Flow flow = Flows.provisionByteBudget(nifi, suffix, objectStore, writtenFiles);
    try (Sampler sampler = new Sampler(redisHost, redisPort)) {
      if (!parameters.isEmpty()) {
        nifi.updateParameters(nifi.parameterContextId(flow.groupName()), parameters);
      }
      Flows.sendBudgetFiles(flow, samples, objectStore);
      during.accept(flow);

      long writes = 0;
      long deadLetters = 0;
      for (Sample sample : samples) {
        writes += sample.records() - sample.failingRecords();
        deadLetters += sample.failingRecords() + (sample.kind() == Kind.CORRUPT ? 1 : 0);
      }
      long expectedWrites = writes;
      long expectedDeadLetters = deadLetters;
      await(
          "the flow handles every file",
          Duration.ofMinutes(4),
          () ->
              nifi.flowFilesIn(flow.groupId(), "PutFile-out" + suffix) >= expectedWrites
                  && nifi.flowFilesIn(flow.groupId(), "DeadLetter" + suffix) >= expectedDeadLetters
                  && nifi.queuedFlowFiles(flow.groupId()) == 0
                  && sampler.isIdle());
      Peaks peaks = sampler.peaks();
      System.out.printf(
          "  %s: peak file budget %d B, record budget %d B, files in the record budget %d, files in the file budget %d,"
              + " lowest inflight %d%n",
          label, peaks.fileInflight(), peaks.recordInflight(), peaks.batches(), peaks.fileLeases(), peaks.minInflight());
      return new Run(peaks, flow, suffix);
    } finally {
      // the assertions read the counts of the flow, so it is removed after them, by cleanUp
      toRemove.add(flow);
    }
  }

  private final List<Flow> toRemove = new ArrayList<>();

  private void cleanUp() {
    for (Flow flow : toRemove) {
      try {
        nifi.deleteGroup(flow.groupId());
        nifi.deleteParameterContext(flow.groupName());
        objectStore.deleteBucketWithObjects(Flows.byteBudgetBucket(flow.groupName()));
      } catch (RuntimeException e) {
        System.err.println("Could not remove " + flow.groupName() + ": " + e.getMessage());
      }
    }
    toRemove.clear();
  }

  private Jedis redis() {
    Jedis redis = new Jedis(redisHost, redisPort);
    redis.select(DATABASE);
    return redis;
  }

  private static long largestNormal(List<Sample> samples) {
    return samples.stream().filter(s -> s.kind() == Kind.NORMAL).mapToLong(s -> s.content().length).max().orElse(0);
  }

  private static String batch() {
    return UUID.randomUUID().toString().substring(0, 8);
  }

  private static long number(String value) {
    return value == null ? 0 : Long.parseLong(value);
  }

  private static void await(String what, Duration atMost, java.util.function.BooleanSupplier condition) {
    long deadline = System.nanoTime() + atMost.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out waiting for: " + what);
      }
      NiFiClient.sleep(500);
    }
  }

  private record Peaks(long fileInflight, long recordInflight, long fileLeases, long batches, long minInflight) {}

  /** Reads the ledger every few milliseconds in the background and keeps the highest and lowest values. */
  private static final class Sampler implements AutoCloseable {
    private final String host;
    private final int port;
    private final AtomicLong maxFile = new AtomicLong();
    private final AtomicLong maxRecord = new AtomicLong();
    private final AtomicLong maxFileLeases = new AtomicLong();
    private final AtomicLong maxBatches = new AtomicLong();
    private final AtomicLong minInflight = new AtomicLong();
    private volatile boolean idle;
    private volatile boolean running = true;
    private final Thread thread;

    Sampler(String host, int port) {
      this.host = host;
      this.port = port;
      thread = new Thread(this::loop, "ledger-sampler");
      thread.setDaemon(true);
      thread.start();
    }

    private void loop() {
      while (running) {
        try (Jedis redis = new Jedis(host, port)) {
          redis.select(DATABASE);
          while (running) {
            long file = number(redis.get(FILE_INFLIGHT));
            long record = number(redis.get(RECORD_INFLIGHT));
            long leases = redis.zcard(FILE_LEASES);
            long batches = redis.hlen(RECORD_BATCHES);
            maxFile.accumulateAndGet(file, Math::max);
            maxRecord.accumulateAndGet(record, Math::max);
            maxFileLeases.accumulateAndGet(leases, Math::max);
            maxBatches.accumulateAndGet(batches, Math::max);
            minInflight.accumulateAndGet(Math.min(file, record), Math::min);
            idle = file == 0 && record == 0 && leases == 0 && batches == 0;
            NiFiClient.sleep(5);
          }
        } catch (RuntimeException e) {
          // Redis is down (the outage scenario): try again
          idle = false;
          NiFiClient.sleep(200);
        }
      }
    }

    /** The last reading found both budgets at zero with no lease or batch. */
    boolean isIdle() {
      return idle;
    }

    Peaks peaks() {
      return new Peaks(maxFile.get(), maxRecord.get(), maxFileLeases.get(), maxBatches.get(), minInflight.get());
    }

    @Override
    public void close() {
      running = false;
      try {
        thread.join(2_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
