package io.opentelemetry.javaagent.instrumentation.nifi.it;

import io.opentelemetry.javaagent.instrumentation.nifi.it.ByteBudgetData.Sample;
import io.opentelemetry.javaagent.instrumentation.nifi.it.DemoData.Generated;
import io.opentelemetry.javaagent.instrumentation.nifi.it.DemoData.Profile;
import io.opentelemetry.javaagent.instrumentation.nifi.it.Flows.Flow;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import redis.clients.jedis.Jedis;

/**
 * Generates Avro files for the {@code byte-budget} flow at a steady rate for a long time, for a demo: every
 * tick stores one file in the flow's bucket, which the flow's ListS3 picks up. The files look like the production
 * ones, see {@link DemoData}. A problem with one file is printed and the next tick goes on. Stops at the end of
 * the duration or on Ctrl-C, and prints what it did.
 */
final class ByteBudgetLoad {
  /** What to generate: for how long, how many files per minute, what the files look like. */
  record Settings(Duration duration, double filesPerMinute, Profile profile, int oddEvery, Long seed) {
    Settings {
      if (duration.isZero() || duration.isNegative()) {
        throw new IllegalArgumentException("The duration must be positive");
      }
      if (!(filesPerMinute > 0)) {
        throw new IllegalArgumentException("The rate must be more than 0 files per minute");
      }
      if (oddEvery < 0) {
        throw new IllegalArgumentException("--odd-every cannot be negative");
      }
    }
  }

  private static final Pattern DURATION_PART = Pattern.compile("(\\d+)([hms])");
  private static final Pattern SIZE = Pattern.compile("(\\d+(?:\\.\\d+)?)\\s*(b|kb|mb|gb)?");
  private static final Duration PROGRESS_EVERY = Duration.ofSeconds(30);
  /** A file with a record this large gets a line of its own in the output. */
  private static final long NOTABLE_RECORD = 10L * 1024 * 1024;

  private final Flow flow;
  private final ObjectStore objectStore;
  private final String redisHost;
  private final int redisPort;
  private final DemoData data = new DemoData();

  // written by the generating thread, read by the progress line and by the summary at shutdown
  private volatile long files;
  private volatile long records;
  private volatile long bytes;
  private volatile long oddFiles;
  private volatile long errors;
  private volatile long largestRecord;

  ByteBudgetLoad(Flow flow, ObjectStore objectStore, String redisHost, int redisPort) {
    this.flow = flow;
    this.objectStore = objectStore;
    this.redisHost = redisHost;
    this.redisPort = redisPort;
  }

  /** {@code 90}, {@code 90s}, {@code 30m}, {@code 2h} or {@code 1h30m}; a number alone is seconds. */
  static Duration parseDuration(String text) {
    String trimmed = text.trim().toLowerCase(Locale.ROOT);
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

  /** {@code 1-36} (or {@code 5} for exactly 5): the lowest and highest record count of a file. */
  static int[] parseRecords(String text) {
    try {
      String[] parts = text.trim().split("-");
      int low = Integer.parseInt(parts[0].trim());
      int high = parts.length > 1 ? Integer.parseInt(parts[1].trim()) : low;
      if (parts.length > 2) {
        throw new NumberFormatException(text);
      }
      return new int[] {low, high};
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Cannot read the records per file '" + text + "'. Use for example 1-36");
    }
  }

  /** {@code 1KB-200MB} (or {@code 1MB} for exactly that): the smallest and largest record size, in bytes. */
  static long[] parseRecordSizes(String text) {
    String[] parts = text.trim().split("-");
    if (parts.length > 2) {
      throw new IllegalArgumentException("Cannot read the record size '" + text + "'. Use for example 1KB-200MB");
    }
    long low = parseSize(parts[0]);
    long high = parts.length > 1 ? parseSize(parts[1]) : low;
    return new long[] {low, high};
  }

  /** {@code 1000}, {@code 1KB}, {@code 1.5MB}, {@code 2GB}: bytes, KB, MB or GB of 1024. */
  static long parseSize(String text) {
    Matcher matcher = SIZE.matcher(text.trim().toLowerCase(Locale.ROOT));
    if (!matcher.matches()) {
      throw new IllegalArgumentException("Cannot read the size '" + text + "'. Use for example 1000, 1KB or 200MB");
    }
    double factor =
        switch (matcher.group(2) == null ? "b" : matcher.group(2)) {
          case "kb" -> 1024.0;
          case "mb" -> 1024.0 * 1024;
          case "gb" -> 1024.0 * 1024 * 1024;
          default -> 1.0;
        };
    return (long) (Double.parseDouble(matcher.group(1)) * factor);
  }

  /** Runs until the duration is over or the JVM is stopped. */
  void run(Settings settings) {
    long intervalNanos = (long) (60_000_000_000.0 / settings.filesPerMinute());
    long start = System.nanoTime();
    long deadline = start + settings.duration().toNanos();
    long nextProgress = start + PROGRESS_EVERY.toNanos();
    String run = UUID.randomUUID().toString().substring(0, 6);
    Random random = settings.seed() == null ? new Random() : new Random(settings.seed());
    Thread summary = new Thread(() -> System.out.println(summary(start)), "load-summary");
    Runtime.getRuntime().addShutdownHook(summary);

    Profile profile = settings.profile();
    System.out.printf(
        "Generating about %.1f files per minute for %s into %s: %d to %d records each, records of %s to %s"
            + " (tail exponent %s)%s%n",
        settings.filesPerMinute(),
        format(settings.duration()),
        Flows.byteBudgetBucket(flow.groupName()),
        profile.minRecords(),
        profile.maxRecords(),
        size(profile.minRecordBytes()),
        size(profile.maxRecordBytes()),
        profile.tail(),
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
        send(settings, random, run, tick, start);
      } catch (RuntimeException e) {
        errors++;
        System.out.println("  could not send file " + tick + ": " + e.getMessage());
      }
      next += intervalNanos;
      // a long pause (a large file to write and upload, NiFi busy, laptop asleep): do not send the missed files in a burst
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

  private void send(Settings settings, Random random, String run, long tick, long start) {
    if (settings.oddEvery() > 0 && tick % settings.oddEvery() == 0) {
      // the empty file and the corrupt file in turn
      List<Sample> odd = ByteBudgetData.oddFiles(run + "-" + tick);
      Sample sample = odd.get((int) ((tick / settings.oddEvery()) % odd.size()));
      Flows.sendBudgetFiles(flow, List.of(sample), objectStore);
      oddFiles++;
      files++;
      bytes += sample.content().length;
      return;
    }
    String key = "demo-" + run + "-" + tick + ".avro";
    Path file = null;
    try {
      file = Files.createTempFile("demo-load-", ".avro");
      Generated generated = data.write(file, settings.profile(), random);
      long size = Files.size(file);
      objectStore.putFile(Flows.byteBudgetBucket(flow.groupName()), key, file);
      files++;
      records += generated.records();
      bytes += size;
      largestRecord = Math.max(largestRecord, generated.largestRecord());
      if (generated.largestRecord() >= NOTABLE_RECORD) {
        System.out.printf(
            "%s %s: %d records, %s, largest record %s%n",
            format(Duration.ofNanos(System.nanoTime() - start)),
            key,
            generated.records(),
            size(size),
            size(generated.largestRecord()));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } finally {
      if (file != null) {
        try {
          Files.deleteIfExists(file);
        } catch (IOException e) {
          System.out.println("  could not delete " + file + ": " + e.getMessage());
        }
      }
    }
  }

  private String progress(long start, long deadline) {
    long now = System.nanoTime();
    return String.format(
        "%s elapsed, %s left: %d files sent (%d records, %s, largest record %s), %d errors; in flight: files %s, records %s",
        format(Duration.ofNanos(now - start)),
        format(Duration.ofNanos(Math.max(0, deadline - now))),
        files,
        records,
        size(bytes),
        size(largestRecord),
        errors,
        inflight("{budget}:file:inflight"),
        inflight("{budget}:record:inflight"));
  }

  private String summary(long start) {
    return String.format(
        "Sent %d files (%d of them empty or corrupt), %d records, %s, largest record %s, in %s, %d errors",
        files,
        oddFiles,
        records,
        size(bytes),
        size(largestRecord),
        format(Duration.ofNanos(System.nanoTime() - start)),
        errors);
  }

  private String inflight(String key) {
    try (Jedis redis = new Jedis(redisHost, redisPort)) {
      redis.select(Integer.parseInt(Flows.BYTE_BUDGET_REDIS_DATABASE));
      String value = redis.get(key);
      return size(value == null ? 0 : Long.parseLong(value));
    } catch (RuntimeException e) {
      return "?";
    }
  }

  /** 1.5 KB, 12.3 MB, 0.2 GB: for the output. */
  static String size(long bytes) {
    if (bytes < 1024) {
      return bytes + " B";
    }
    if (bytes < 1024L * 1024) {
      return String.format(Locale.ROOT, "%.1f KB", bytes / 1024.0);
    }
    if (bytes < 1024L * 1024 * 1024) {
      return String.format(Locale.ROOT, "%.1f MB", bytes / (1024.0 * 1024.0));
    }
    return String.format(Locale.ROOT, "%.2f GB", bytes / (1024.0 * 1024.0 * 1024.0));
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
