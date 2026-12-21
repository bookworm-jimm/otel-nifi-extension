package io.opentelemetry.javaagent.instrumentation.nifi.it;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Random;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;

/**
 * Avro files that look like the production ones, for the demo: a few records to a few dozen in a file, each record
 * from about 1 KB up to about 200 MB, and the large ones rare. Same schema as {@link ByteBudgetData}, so the flow
 * handles them the same way (fields {@code id}, {@code number_to_multiply} and {@code payload}).
 *
 * <p>The size of a record follows a Pareto distribution cut off at the maximum: with the tail exponent {@code a} the
 * chance of a record being larger than {@code x} is about {@code (min / x) ^ a}. At 0.8 and the default range
 * that is 1 record in 250 above 1 MB, 1 in 1,600 above 10 MB and 1 in 10,000 above 100 MB; the average record is
 * about 40 KB. A smaller exponent gives more large records.
 *
 * <p>A generator keeps one payload of the largest size so far and every record uses a prefix of it, and files go
 * to disk while they are written: a 200 MB record costs this process about 700 MB of heap, not more files' worth.
 */
final class DemoData {
  /** What to generate: records per file, size of a record, how fast the sizes thin out. */
  record Profile(int minRecords, int maxRecords, long minRecordBytes, long maxRecordBytes, double tail) {
    Profile {
      if (minRecords < 1 || maxRecords < minRecords) {
        throw new IllegalArgumentException("The records per file must be a range of at least 1, like 1-36");
      }
      if (minRecordBytes < RECORD_OVERHEAD + 1 || maxRecordBytes < minRecordBytes) {
        throw new IllegalArgumentException(
            "The record size must be a range of at least " + (RECORD_OVERHEAD + 1) + " bytes, like 1KB-200MB");
      }
      if (!(tail > 0)) {
        throw new IllegalArgumentException("The tail exponent must be more than 0");
      }
    }

    /** One record size: truncated Pareto between the minimum and the maximum, by inverse transform sampling. */
    long recordBytes(Random random) {
      if (maxRecordBytes == minRecordBytes) {
        return minRecordBytes;
      }
      double kept = 1 - Math.pow((double) minRecordBytes / maxRecordBytes, tail);
      double size = minRecordBytes / Math.pow(1 - random.nextDouble() * kept, 1 / tail);
      return Math.min(maxRecordBytes, Math.max(minRecordBytes, (long) size));
    }
  }

  /** What a written file holds: its records and the size of its largest record. */
  record Generated(int records, long largestRecord) {}

  /** Bytes of a record that are not the payload: the id, the number and the length of the payload. */
  private static final int RECORD_OVERHEAD = 16;

  private static final String CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

  private byte[] payload = new byte[0];

  /** Writes an Avro file with a random number of records of random sizes. */
  Generated write(Path file, Profile profile, Random random) throws IOException {
    int records = profile.minRecords() + random.nextInt(profile.maxRecords() - profile.minRecords() + 1);
    long largest = 0;
    try (DataFileWriter<GenericRecord> writer =
        new DataFileWriter<>(new GenericDatumWriter<>(ByteBudgetData.SCHEMA))) {
      writer.create(ByteBudgetData.SCHEMA, file.toFile());
      for (int i = 0; i < records; i++) {
        long size = profile.recordBytes(random);
        largest = Math.max(largest, size);
        int payloadBytes = (int) (size - RECORD_OVERHEAD);
        GenericRecord record = new GenericData.Record(ByteBudgetData.SCHEMA);
        record.put("id", (long) i);
        record.put("number_to_multiply", i + 1);
        // a prefix of the shared payload, not a copy
        record.put("payload", new Utf8(payload(payloadBytes, profile.maxRecordBytes(), random)).setByteLength(payloadBytes));
        writer.append(record);
      }
    }
    return new Generated(records, largest);
  }

  /** The shared payload, at least this long: letters and digits, so it needs no escaping in JSON. */
  private byte[] payload(int length, long maxRecordBytes, Random random) {
    if (payload.length >= length) {
      return payload;
    }
    // grow by doubling, but never past the largest record that can come
    int newLength = (int) Math.max(length, Math.min(2L * payload.length, maxRecordBytes));
    byte[] grown = new byte[newLength];
    int filled = Math.min(payload.length, newLength);
    System.arraycopy(payload, 0, grown, 0, filled);
    if (filled == 0) {
      int block = Math.min(newLength, 4096);
      for (int i = 0; i < block; i++) {
        grown[i] = (byte) CHARS.charAt(random.nextInt(CHARS.length()));
      }
      filled = block;
    }
    while (filled < newLength) {
      int copy = Math.min(filled, newLength - filled);
      System.arraycopy(grown, 0, grown, filled, copy);
      filled += copy;
    }
    payload = grown;
    return payload;
  }
}
