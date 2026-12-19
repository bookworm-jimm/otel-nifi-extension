package io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.bytebudget;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.processor.DataUnit;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.redis.RedisConnectionPool;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.ReturnType;

/**
 * The two byte budgets of docs/byte-budget-flow-control.md, kept in Redis (use a connection pool with
 * its own database number). Redis only stores what is in flight; the limits and the multiplier are
 * properties of this service, which are read when it is enabled. Bind them to parameters: NiFi then
 * restarts the service (and the processors that use it) when a parameter changes.
 *
 * <p>Each operation is one Lua script, so it is atomic across the nodes of a cluster.
 */
@Tags({"budget", "redis", "test"})
@CapabilityDescription(
    "File and record byte budgets with leases, kept in Redis. Used by AcquireByteBudget,"
        + " HandoffByteBudget and ReleaseByteBudget.")
public class RedisByteBudgetService extends AbstractControllerService implements ByteBudgetService {
  static final PropertyDescriptor REDIS_POOL =
      new PropertyDescriptor.Builder()
          .name("Redis Connection Pool")
          .description("Connection pool of the Redis that holds the ledger. Give it its own database number.")
          .identifiesControllerService(RedisConnectionPool.class)
          .required(true)
          .build();

  static final PropertyDescriptor FILE_LIMIT =
      new PropertyDescriptor.Builder()
          .name("File Budget Limit")
          .description("Bytes of original files that may be admitted but not yet split.")
          .required(true)
          .defaultValue("1 GB")
          .addValidator(StandardValidators.DATA_SIZE_VALIDATOR)
          .build();

  static final PropertyDescriptor RECORD_LIMIT =
      new PropertyDescriptor.Builder()
          .name("Record Budget Limit")
          .description("Bytes (original file size times the multiplier) of files whose records are being processed.")
          .required(true)
          .defaultValue("1 GB")
          .addValidator(StandardValidators.DATA_SIZE_VALIDATOR)
          .build();

  static final PropertyDescriptor RECORD_MULTIPLIER =
      new PropertyDescriptor.Builder()
          .name("Record Bytes Multiplier")
          .description(
              "Scales the original file size into the charge to the record budget. Raise it for compressed Avro,"
                  + " which expands in memory. A change applies to files handed off afterwards.")
          .required(true)
          .defaultValue("1.0")
          .addValidator(StandardValidators.NUMBER_VALIDATOR)
          .addValidator(
              (subject, input, context) ->
                  new org.apache.nifi.components.ValidationResult.Builder()
                      .subject(subject)
                      .input(input)
                      .valid(isPositive(input))
                      .explanation("must be greater than 0")
                      .build())
          .build();

  static final PropertyDescriptor LEASE_TTL =
      new PropertyDescriptor.Builder()
          .name("Lease TTL")
          .description(
              "How long a charge is kept without a release. After that the next gate call credits it back (a record"
                  + " that ended without a release, a lost FlowFile).")
          .required(true)
          .defaultValue("2 hours")
          .addValidator(StandardValidators.TIME_PERIOD_VALIDATOR)
          .build();

  static final PropertyDescriptor KEY_PREFIX =
      new PropertyDescriptor.Builder()
          .name("Key Prefix")
          .description("Prefix of the Redis keys. The default hash tag keeps all keys in one slot.")
          .required(true)
          .defaultValue("{budget}")
          .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
          .build();

  private static final List<PropertyDescriptor> PROPERTIES =
      List.of(REDIS_POOL, FILE_LIMIT, RECORD_LIMIT, RECORD_MULTIPLIER, LEASE_TTL, KEY_PREFIX);

  private static final String ACQUIRE_FILE = script("acquire_file.lua");
  private static final String HANDOFF = script("handoff.lua");
  private static final String RELEASE_FILE = script("release_file.lua");
  private static final String RELEASE_RECORD = script("release_record.lua");
  private static final String DROP_BATCH = script("drop_batch.lua");

  private volatile RedisConnectionPool pool;
  private volatile long fileLimit;
  private volatile long recordLimit;
  private volatile double multiplier;
  private volatile long ttlMillis;
  private volatile String fileInflight;
  private volatile String fileLeases;
  private volatile String recordInflight;
  private volatile String recordLeases;
  private volatile String recordBatches;

  @Override
  protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
    return PROPERTIES;
  }

  @OnEnabled
  public void onEnabled(ConfigurationContext context) {
    pool = context.getProperty(REDIS_POOL).asControllerService(RedisConnectionPool.class);
    fileLimit = context.getProperty(FILE_LIMIT).asDataSize(DataUnit.B).longValue();
    recordLimit = context.getProperty(RECORD_LIMIT).asDataSize(DataUnit.B).longValue();
    multiplier = context.getProperty(RECORD_MULTIPLIER).asDouble();
    ttlMillis = context.getProperty(LEASE_TTL).asTimePeriod(TimeUnit.MILLISECONDS);
    String prefix = context.getProperty(KEY_PREFIX).getValue();
    fileInflight = prefix + ":file:inflight";
    fileLeases = prefix + ":file:leases";
    recordInflight = prefix + ":record:inflight";
    recordLeases = prefix + ":record:leases";
    recordBatches = prefix + ":record:batches";
    getLogger()
        .info(
            "Byte budgets: file limit {} B, record limit {} B, multiplier {}, lease TTL {} ms",
            fileLimit,
            recordLimit,
            multiplier,
            ttlMillis);
  }

  @Override
  public boolean acquireFile(String leaseId, long bytes) {
    List<?> result =
        eval(
            ACQUIRE_FILE,
            List.of(fileInflight, fileLeases),
            List.of(fileLimit, leaseId, bytes, ttlMillis));
    logExpired("file", result, 2, 3);
    return number(result, 0) == 1;
  }

  @Override
  public long handoff(String fileId, long fileBytes) {
    long total = (long) Math.ceil(fileBytes * multiplier);
    List<?> result =
        eval(
            HANDOFF,
            List.of(fileInflight, fileLeases, recordInflight, recordLeases, recordBatches),
            List.of(fileId + "|" + fileBytes, fileBytes, fileId, total, recordLimit, ttlMillis));
    long freed = number(result, 2);
    if (freed > 0) {
      getLogger().warn("Record budget: expired batches credited back {} B (a record ended without a release)", freed);
    }
    return number(result, 0) == 1 ? total : -1;
  }

  @Override
  public void releaseFile(String leaseId, long bytes) {
    eval(RELEASE_FILE, List.of(fileInflight, fileLeases), List.of(leaseId, bytes));
  }

  @Override
  public long releaseRecord(String fileId, long shareBytes) {
    return number(
        eval(
            RELEASE_RECORD,
            List.of(recordInflight, recordLeases, recordBatches),
            List.of(fileId, shareBytes)),
        0);
  }

  @Override
  public long dropBatch(String fileId) {
    return number(
        eval(DROP_BATCH, List.of(recordInflight, recordLeases, recordBatches), List.of(fileId)), 0);
  }

  private void logExpired(String budget, List<?> result, int countIndex, int bytesIndex) {
    long count = number(result, countIndex);
    if (count > 0) {
      getLogger()
          .warn(
              "{} budget: {} expired lease(s) credited back, {} B (an item ended without a release)",
              budget,
              count,
              number(result, bytesIndex));
    }
  }

  private List<?> eval(String script, List<String> keys, List<Object> args) {
    byte[][] keysAndArgs = new byte[keys.size() + args.size()][];
    int i = 0;
    for (String key : keys) {
      keysAndArgs[i++] = key.getBytes(StandardCharsets.UTF_8);
    }
    for (Object arg : args) {
      keysAndArgs[i++] = String.valueOf(arg).getBytes(StandardCharsets.UTF_8);
    }
    try (RedisConnection connection = pool.getConnection()) {
      Object result =
          connection
              .scriptingCommands()
              .eval(script.getBytes(StandardCharsets.UTF_8), ReturnType.MULTI, keys.size(), keysAndArgs);
      return (List<?>) result;
    } catch (RuntimeException e) {
      throw new ByteBudgetException("Redis call failed: " + e.getMessage(), e);
    }
  }

  private static long number(List<?> result, int index) {
    return ((Number) result.get(index)).longValue();
  }

  private static boolean isPositive(String input) {
    try {
      return Double.parseDouble(input) > 0;
    } catch (NumberFormatException e) {
      return false;
    }
  }

  private static String script(String name) {
    try (InputStream in = RedisByteBudgetService.class.getResourceAsStream("/bytebudget/" + name)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException | RuntimeException e) {
      throw new IllegalStateException("Cannot load script " + name, e);
    }
  }
}
