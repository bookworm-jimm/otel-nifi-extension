package io.opentelemetry.javaagent.instrumentation.nifi.it;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import redis.clients.jedis.Jedis;

/**
 * Prints NiFi's heap and garbage collection every few seconds, from the system diagnostics of the NiFi API, next to
 * the bytes in flight of the byte budgets, so the effect of the load on the JVM can be watched. One line per
 * sample (per node in a cluster); the garbage collector columns show what happened since the previous line.
 *
 * <pre>
 * time  heap used  heap total  heap max  used  non-heap  threads  load  GC time%  (per collector: runs, ms, total ms)  files  records
 * </pre>
 *
 * A NiFi that does not answer (busy collecting garbage, restarting, dead) prints a line saying so and the watch
 * goes on.
 */
final class DiagnosticsWatch {
  private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");
  private static final int HEADER_EVERY = 20;

  /** The collector counters of the previous sample of a node, to print what changed. */
  private record Previous(long atNanos, Map<String, long[]> collectors) {}

  private final NiFiClient nifi;
  private final String redisHost;
  private final int redisPort;
  private final Map<String, Previous> previous = new HashMap<>();
  private List<String> collectorNames = List.of();
  private int rows;

  DiagnosticsWatch(NiFiClient nifi, String redisHost, int redisPort) {
    this.nifi = nifi;
    this.redisHost = redisHost;
    this.redisPort = redisPort;
  }

  /** Samples every {@code interval} until the duration is over ({@code null}: until the JVM is stopped). */
  void run(Duration interval, Duration duration) {
    long deadline = duration == null ? Long.MAX_VALUE : System.nanoTime() + duration.toNanos();
    System.out.printf(
        "Heap and garbage collection of NiFi every %d s%s. Stop it with Ctrl-C.%n",
        interval.toSeconds(), duration == null ? "" : " for " + duration.toSeconds() + " s");
    while (System.nanoTime() < deadline) {
      long started = System.nanoTime();
      sample();
      long rest = interval.toNanos() - (System.nanoTime() - started);
      if (rest > 0) {
        try {
          Thread.sleep(rest / 1_000_000, (int) (rest % 1_000_000));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private void sample() {
    String time = LocalTime.now().format(TIME);
    JsonNode diagnostics;
    try {
      diagnostics = nifi.systemDiagnostics();
    } catch (RuntimeException e) {
      System.out.printf("%s NiFi did not answer: %s%n", time, e.getMessage());
      return;
    }
    // a cluster has a snapshot per node; a single node only the aggregate
    JsonNode nodes = diagnostics.path("nodeSnapshots");
    if (nodes.isArray() && nodes.size() > 0) {
      for (JsonNode node : nodes) {
        row(time, node.path("address").asText("node") + ":" + node.path("apiPort").asText(), node.path("snapshot"));
      }
    } else {
      row(time, null, diagnostics.path("aggregateSnapshot"));
    }
  }

  private void row(String time, String node, JsonNode snapshot) {
    List<String> names = new ArrayList<>();
    Map<String, long[]> collectors = new java.util.LinkedHashMap<>();
    for (JsonNode gc : snapshot.path("garbageCollection")) {
      names.add(gc.path("name").asText());
      collectors.put(gc.path("name").asText(), new long[] {gc.path("collectionCount").asLong(), gc.path("collectionMillis").asLong()});
    }
    if (collectorNames.isEmpty() || rows % HEADER_EVERY == 0) {
      if (collectorNames.isEmpty()) {
        collectorNames = names;
      }
      header(node != null);
    }
    rows++;

    long now = System.nanoTime();
    String key = node == null ? "" : node;
    Previous before = previous.get(key);
    long elapsedMillis = before == null ? 0 : (now - before.atNanos()) / 1_000_000;
    long gcMillisDelta = 0;
    StringBuilder gc = new StringBuilder();
    for (String name : collectorNames) {
      long[] current = collectors.getOrDefault(name, new long[] {0, 0});
      long[] old = before == null ? null : before.collectors().get(name);
      long runs = old == null ? 0 : current[0] - old[0];
      long millis = old == null ? 0 : current[1] - old[1];
      gcMillisDelta += millis;
      gc.append(String.format(Locale.ROOT, "  %5d %6d %9d", runs, millis, current[1]));
    }
    previous.put(key, new Previous(now, collectors));

    long used = snapshot.path("usedHeapBytes").asLong();
    long max = snapshot.path("maxHeapBytes").asLong();
    String gcShare = elapsedMillis > 0 ? String.format(Locale.ROOT, "%.1f", 100.0 * gcMillisDelta / elapsedMillis) : "-";
    System.out.printf(
        Locale.ROOT,
        "%s %s%10s %10s %10s %6.1f%% %9s %7d %5.2f %8s%s  %9s %9s%n",
        time,
        node == null ? "" : String.format("%-21s ", node),
        ByteBudgetLoad.size(used),
        ByteBudgetLoad.size(snapshot.path("totalHeapBytes").asLong()),
        ByteBudgetLoad.size(max),
        max > 0 ? 100.0 * used / max : 0.0,
        ByteBudgetLoad.size(snapshot.path("usedNonHeapBytes").asLong()),
        snapshot.path("totalThreads").asInt(),
        snapshot.path("processorLoadAverage").asDouble(),
        gcShare,
        gc,
        inflight("{budget}:file:inflight"),
        inflight("{budget}:record:inflight"));
  }

  private void header(boolean withNode) {
    StringBuilder top = new StringBuilder();
    StringBuilder sub = new StringBuilder();
    top.append(String.format("%-8s %s%10s %10s %10s %7s %9s %7s %5s %8s", "time", withNode ? String.format("%-21s ", "node") : "", "heap used", "heap total", "heap max", "used", "non-heap", "threads", "load", "GC time%"));
    for (String name : collectorNames) {
      top.append(String.format("  %-23s", name.length() > 23 ? name.substring(0, 23) : name));
      sub.append(String.format("  %5s %6s %9s", "runs", "ms", "total ms"));
    }
    top.append(String.format("  %9s %9s", "in flight", ""));
    sub.append(String.format("  %9s %9s", "files", "records"));
    System.out.println();
    System.out.println(top);
    // the second line names the collector columns: runs and milliseconds since the previous line, and the total
    System.out.printf("%-8s %s%10s %10s %10s %7s %9s %7s %5s %8s%s%n", "", withNode ? String.format("%-21s ", "") : "", "", "", "", "", "", "", "", "", sub);
  }

  private String inflight(String key) {
    try (Jedis redis = new Jedis(redisHost, redisPort)) {
      redis.select(Integer.parseInt(Flows.BYTE_BUDGET_REDIS_DATABASE));
      String value = redis.get(key);
      return ByteBudgetLoad.size(value == null ? 0 : Long.parseLong(value));
    } catch (RuntimeException e) {
      return "?";
    }
  }
}
