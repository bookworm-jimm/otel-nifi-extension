package io.opentelemetry.javaagent.instrumentation.nifi.it;

import io.opentelemetry.javaagent.instrumentation.nifi.it.ByteBudgetData.Sample;
import io.opentelemetry.javaagent.instrumentation.nifi.it.Flows.Flow;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import redis.clients.jedis.Jedis;

/**
 * Generates Avro files for the {@code byte-budget} flow at a steady rate for a long time, for a demo: every
 * tick stores one file in the flow's bucket and runs ListS3 once. A problem with one file is printed and the
 * next tick goes on. Stops at the end of the duration or on Ctrl-C, and prints what it did.
 */
final class ByteBudgetLoad {
  /** What to generate: for how long, how many files per minute, how many records in each file in turn. */
  record Settings(Duration duration, double filesPerMinute, int[] records, int oddEvery) {
    Settings {
      if (duration.isZero() || duration.isNegative()) {
        throw new IllegalArgumentException("The duration must be positive");
      }
      if (!(filesPerMinute > 0)) {
        throw new IllegalArgumentException("The rate must be more than 0 files per minute");
      }
      if (records.length == 0) {
        throw new IllegalArgumentException("Give at least one record count");
      }
      if (oddEvery < 0) {
        throw new IllegalArgumentException("--odd-every cannot be negative");
      }
    }
  }

  private static final Pattern DURATION_PART = Pattern.compile("(\\d+)([hms])");
  private static final Duration PROGRESS_EVERY = Duration.ofSeconds(30);

  private final NiFiClient nifi;
  private final Flow flow;
  private final ObjectStore objectStore;
  private final String redisHost;
  private final int redisPort;

  // written by the generating thread, read by the progress line and by the summary at shutdown
  private volatile long files;
  private volatile long records;
  private volatile long bytes;
  private volatile long oddFiles;
  private volatile long errors;

  ByteBudgetLoad(NiFiClient nifi, Flow flow, ObjectStore objectStore, String redisHost, int redisPort) {
    this.nifi = nifi;
    this.flow = flow;
    this.objectStore = objectStore;
    this.redisHost = redisHost;
    this.redisPort = redisPort;
  }

  /** {@code 90}, {@code 90s}, {@code 30m}, {@code 2h} or {@code 1h30m}; a number alone is seconds. */
  static Duration parseDuration(String text) {
    String trimmed = text.trim().toLowerCase(java.util.Locale.ROOT);
    if (trimmed.matches("\\d+")) {
      return Duration.ofSeconds(Long.parseLong(trimmed));
    }
    Matcher matcher = DURATION_PART.matcher(trimmed);
    long seconds = 0;
    int end = 0;
    while (matcher.find() && matcher.start() == end) {
      long value = Long.parseLong(matcher.group(1));
      seconds += value * switch (matcher.group(2)) {
        case "h" -> 3600;
        case "m" -> 60;
        default -> 1;
      };
      end = matcher.end();
    }
    if (end == 0 || end != trimmed.length()) {
      throw new IllegalArgumentException("Cannot read the duration '" + text + "'. Use for example 90s, 30m, 2h or 1h30m");
    }
    return Duration.ofSeconds(seconds);
  }

  /** {@code 200,300,400}: the record counts the files get in turn. */
  static int[] parseRecords(String text) {
    try {
      return java.util.Arrays.stream(text.split(",")).map(String::trim).mapToInt(Integer::parseInt).toArray();
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Cannot read the record counts '" + text + "'. Use for example 300 or 200,300,400");
    }
  }

  /** Runs until the duration is over or the JVM is stopped. */
  void run(Settings settings) {
    long intervalNanos = (long) (60_000_000_000.0 / settings.filesPerMinute());
    long start = System.nanoTime();
    long deadline = start + settings.duration().toNanos();
    long nextProgress = start + PROGRESS_EVERY.toNanos();
    String run = UUID.randomUUID().toString().substring(0, 6);
    Thread summary = new Thread(() -> System.out.println(summary(start)), "load-summary");
    Runtime.getRuntime().addShutdownHook(summary);

    System.out.printf(
        "Generating about %.1f files per minute (%s records each, in turn) for %s into %s%s%n",
        settings.filesPerMinute(),
        java.util.Arrays.toString(settings.records()),
        format(settings.duration()),
        Flows.byteBudgetBucket(flow.groupName()),
        settings.oddEvery() > 0 ? ", every " + settings.oddEvery() + "th file empty or corrupt" : "");
    System.out.println("Stop it with Ctrl-C.");

    long next = start;
    long tick = 0;
    while (next < deadline) {
      long wait = next - System.nanoTime();
      if (wait > 0) {
        sleepNanos(wait);
      }
      tick++;
      try {
        send(settings, run, tick);
      } catch (RuntimeException e) {
        errors++;
        System.out.println("  could not send file " + tick + ": " + e.getMessage());
      }
      next += intervalNanos;
      // a long pause (NiFi busy, laptop asleep): do not send the missed files in a burst
      if (System.nanoTime() - next > 5 * intervalNanos) {
        next = System.nanoTime();
      }
      if (System.nanoTime() >= nextProgress) {
        System.out.println(progress(start, deadline));
        nextProgress += PROGRESS_EVERY.toNanos();
      }
    }
    Runtime.getRuntime().removeShutdownHook(summary);
    System.out.println(summary(start));
  }

  private void send(Settings settings, String run, long tick) {
    Sample sample;
    if (settings.oddEvery() > 0 && tick % settings.oddEvery() == 0) {
      // the empty file and the corrupt file in turn
      List<Sample> odd = ByteBudgetData.oddFiles(run + "-" + tick);
      sample = odd.get((int) ((tick / settings.oddEvery()) % odd.size()));
      oddFiles++;
    } else {
      int count = settings.records()[(int) ((tick - 1) % settings.records().length)];
      sample = ByteBudgetData.normal("demo-" + run + "-" + tick + ".avro", count, tick);
    }
    Flows.sendBudgetFiles(nifi, flow, List.of(sample), objectStore);
    files++;
    records += sample.records();
    bytes += sample.content().length;
  }

  private String progress(long start, long deadline) {
    long now = System.nanoTime();
    return String.format(
        "%s elapsed, %s left: %d files sent (%d records, %s), %d errors; in flight: files %s, records %s",
        format(Duration.ofNanos(now - start)),
        format(Duration.ofNanos(Math.max(0, deadline - now))),
        files,
        records,
        megabytes(bytes),
        errors,
        inflight("{budget}:file:inflight"),
        inflight("{budget}:record:inflight"));
  }

  private String summary(long start) {
    return String.format(
        "Sent %d files (%d of them empty or corrupt), %d records, %s in %s, %d errors",
        files, oddFiles, records, megabytes(bytes), format(Duration.ofNanos(System.nanoTime() - start)), errors);
  }

  private String inflight(String key) {
    try (Jedis redis = new Jedis(redisHost, redisPort)) {
      redis.select(Integer.parseInt(Flows.BYTE_BUDGET_REDIS_DATABASE));
      String value = redis.get(key);
      return megabytes(value == null ? 0 : Long.parseLong(value));
    } catch (RuntimeException e) {
      return "?";
    }
  }

  private static String megabytes(long bytes) {
    return String.format("%.1f MB", bytes / (1024.0 * 1024.0));
  }

  private static String format(Duration duration) {
    return String.format("%d:%02d:%02d", duration.toHours(), duration.toMinutesPart(), duration.toSecondsPart());
  }

  private static void sleepNanos(long nanos) {
    try {
      Thread.sleep(nanos / 1_000_000, (int) (nanos % 1_000_000));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
