package io.opentelemetry.javaagent.instrumentation.nifi.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import redis.clients.jedis.Jedis;

/**
 * Runs the Lua scripts of the byte-budget service (src/itProcessor/resources/bytebudget) directly
 * against Redis, in database 2 under its own key prefix, so the arithmetic of the budgets can be
 * checked without NiFi: the admission rule (remaining must be positive, the last charge may overshoot), idempotence,
 * the atomic handoff, the capped record shares, and what the lease expiry credits back.
 */
final class ByteBudgetScriptChecks implements AutoCloseable {
  private static final Path SCRIPTS = Path.of("src/itProcessor/resources/bytebudget");
  private static final String PREFIX = "{scripttest}";
  private static final long LONG_TTL = 3_600_000;

  private static final String FILE_INFLIGHT = PREFIX + ":file:inflight";
  private static final String FILE_LEASES = PREFIX + ":file:leases";
  private static final String RECORD_INFLIGHT = PREFIX + ":record:inflight";
  private static final String RECORD_LEASES = PREFIX + ":record:leases";
  private static final String RECORD_BATCHES = PREFIX + ":record:batches";

  private final Jedis redis;

  ByteBudgetScriptChecks(String host, int port) {
    redis = new Jedis(host, port);
    redis.select(2);
  }

  /** The checks by name, to run one after the other. Each starts from an empty ledger. */
  Map<String, Runnable> checks() {
    Map<String, Runnable> checks = new LinkedHashMap<>();
    checks.put("file budget: admits while remaining is positive, may overshoot, repeat is not charged twice", this::fileAdmission);
    checks.put("file budget: a lease that expired is credited back once", this::fileLeaseExpiry);
    checks.put("handoff: a full record budget changes nothing, then it is one atomic swap", this::handoffIsAtomic);
    checks.put("record shares: capped at what the batch holds, batch removed at zero", this::recordShares);
    checks.put("drop batch: credits what is left, once", this::dropBatch);
    checks.put("record batch: an expired batch is credited back, late shares credit nothing", this::recordBatchExpiry);
    return checks;
  }

  private void fileAdmission() {
    reset();
    assertThat(acquire("a", 600, 1000)).containsExactly(1L, 600L, 0L, 0L);
    // 600 < 1000: admitted, and the charge takes it past the limit
    assertThat(acquire("b", 600, 1000)).containsExactly(1L, 1200L, 0L, 0L);
    // remaining is negative: nothing more gets in
    assertThat(acquire("c", 100, 1000)).containsExactly(0L, 1200L, 0L, 0L);
    // the same file again is granted and not charged again
    assertThat(acquire("a", 600, 1000)).containsExactly(1L, 1200L, 0L, 0L);
    assertThat(releaseFile("a", 600)).containsExactly(1L, 600L);
    // a second release credits nothing
    assertThat(releaseFile("a", 600)).containsExactly(0L, 600L);
    assertThat(acquire("c", 100, 1000)).containsExactly(1L, 700L, 0L, 0L);
  }

  private void fileLeaseExpiry() {
    reset();
    assertThat(acquire("x", 500, 1000, 200)).first().isEqualTo(1L);
    sleep(500);
    // the next call credits the expired lease (one lease, 500 bytes) before it decides
    assertThat(acquire("y", 100, 1000)).containsExactly(1L, 100L, 1L, 500L);
    // x is released after it expired: no second credit
    assertThat(releaseFile("x", 500)).containsExactly(0L, 100L);
  }

  private void handoffIsAtomic() {
    reset();
    acquire("f1", 400, 1000);
    redis.set(RECORD_INFLIGHT, "1000");
    // record budget full: refused, and nothing moved
    assertThat(handoff("f1", 400, 400, 1000, LONG_TTL)).containsExactly(0L, 1000L, 0L);
    assertThat(redis.get(FILE_INFLIGHT)).isEqualTo("400");
    assertThat(redis.zscore(FILE_LEASES, "f1|400")).isNotNull();
    assertThat(redis.hexists(RECORD_BATCHES, "f1")).isFalse();

    redis.set(RECORD_INFLIGHT, "999");
    // room (999 < 1000): the file charge goes, the record charge comes, in one call
    assertThat(handoff("f1", 400, 400, 1000, LONG_TTL)).containsExactly(1L, 1399L, 0L);
    assertThat(redis.get(FILE_INFLIGHT)).isEqualTo("0");
    assertThat(redis.zscore(FILE_LEASES, "f1|400")).isNull();
    assertThat(redis.hget(RECORD_BATCHES, "f1")).isEqualTo("400");
    assertThat(redis.zscore(RECORD_LEASES, "f1")).isNotNull();

    // the same file again: no second charge
    assertThat(handoff("f1", 400, 400, 1000, LONG_TTL)).containsExactly(1L, 1399L, 0L);
    assertThat(redis.get(FILE_INFLIGHT)).isEqualTo("0");
  }

  private void recordShares() {
    reset();
    acquire("f2", 100, 1000);
    handoff("f2", 100, 100, 1000, LONG_TTL);
    assertThat(redis.get(RECORD_INFLIGHT)).isEqualTo("100");
    assertThat(releaseRecord("f2", 40)).containsExactly(40L, 60L);
    assertThat(releaseRecord("f2", 40)).containsExactly(40L, 20L);
    // only 20 left in the batch: the credit is capped, and the batch is gone
    assertThat(releaseRecord("f2", 40)).containsExactly(20L, 0L);
    assertThat(redis.hexists(RECORD_BATCHES, "f2")).isFalse();
    assertThat(redis.zscore(RECORD_LEASES, "f2")).isNull();
    assertThat(releaseRecord("f2", 40)).containsExactly(0L, 0L);
  }

  private void dropBatch() {
    reset();
    acquire("f3", 100, 1000);
    handoff("f3", 100, 100, 1000, LONG_TTL);
    releaseRecord("f3", 30);
    assertThat(run("drop_batch.lua", List.of(RECORD_INFLIGHT, RECORD_LEASES, RECORD_BATCHES), "f3"))
        .containsExactly(70L, 0L);
    assertThat(run("drop_batch.lua", List.of(RECORD_INFLIGHT, RECORD_LEASES, RECORD_BATCHES), "f3"))
        .containsExactly(0L, 0L);
  }

  private void recordBatchExpiry() {
    reset();
    acquire("fx", 300, 1000);
    handoff("fx", 300, 300, 1000, 200);
    sleep(500);
    acquire("fy", 50, 1000);
    // the next handoff credits the expired batch (300) first
    assertThat(handoff("fy", 50, 50, 1000, LONG_TTL)).containsExactly(1L, 50L, 300L);
    // shares of the expired batch credit nothing
    assertThat(releaseRecord("fx", 100)).containsExactly(0L, 50L);
  }

  private void reset() {
    redis.del(FILE_INFLIGHT, FILE_LEASES, RECORD_INFLIGHT, RECORD_LEASES, RECORD_BATCHES);
  }

  private List<Long> acquire(String id, long bytes, long limit) {
    return acquire(id, bytes, limit, LONG_TTL);
  }

  private List<Long> acquire(String id, long bytes, long limit, long ttlMillis) {
    return run("acquire_file.lua", List.of(FILE_INFLIGHT, FILE_LEASES), limit, id, bytes, ttlMillis);
  }

  private List<Long> releaseFile(String id, long bytes) {
    return run("release_file.lua", List.of(FILE_INFLIGHT, FILE_LEASES), id, bytes);
  }

  private List<Long> handoff(String id, long fileBytes, long total, long recordLimit, long ttlMillis) {
    return run(
        "handoff.lua",
        List.of(FILE_INFLIGHT, FILE_LEASES, RECORD_INFLIGHT, RECORD_LEASES, RECORD_BATCHES),
        id + "|" + fileBytes,
        fileBytes,
        id,
        total,
        recordLimit,
        ttlMillis);
  }

  private List<Long> releaseRecord(String id, long share) {
    return run("release_record.lua", List.of(RECORD_INFLIGHT, RECORD_LEASES, RECORD_BATCHES), id, share);
  }

  private List<Long> run(String script, List<String> keys, Object... args) {
    List<String> arguments = new ArrayList<>();
    for (Object arg : args) {
      arguments.add(String.valueOf(arg));
    }
    try {
      Object result = redis.eval(Files.readString(SCRIPTS.resolve(script)), keys, arguments);
      List<Long> numbers = new ArrayList<>();
      for (Object element : (List<?>) result) {
        numbers.add(((Number) element).longValue());
      }
      return numbers;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void sleep(long millis) {
    NiFiClient.sleep(millis);
  }

  @Override
  public void close() {
    reset();
    redis.close();
  }
}
