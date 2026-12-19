package io.opentelemetry.javaagent.instrumentation.nifi.it;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;

/**
 * Sample files for the {@code byte-budget} flow: Avro data files with records of about 1 KB each
 * (so a record count is also a size), plus the two odd files the flow has to survive.
 *
 * <ul>
 *   <li>normal files, 200, 300 or 400 records each (about 200 to 400 KB)
 *   <li>{@code empty-*}: a valid Avro file with no records (SplitAvro sends only the original, with
 *       fragment.count 0)
 *   <li>{@code corrupt-*}: bytes that are not Avro (SplitAvro routes the file to failure)
 * </ul>
 *
 * Every record has {@code number_to_multiply}, its position in the file plus one: the flow converts the record to
 * JSON and adds {@code multiplied_number}, that number times {@link Flows#BYTE_BUDGET_MULTIPLY_BY}.
 *
 * <p>The flow's write step fails the records whose index is 6 modulo 7, so a file with n records has
 * n / 7 failing records.
 */
final class ByteBudgetData {
  static final Schema SCHEMA =
      new Schema.Parser()
          .parse(
              """
              {"type":"record","name":"Event","fields":[
                {"name":"id","type":"long"},
                {"name":"number_to_multiply","type":"int"},
                {"name":"payload","type":"string"}]}
              """);

  private static final int PAYLOAD_CHARS = 1000;
  private static final int[] RECORDS_PER_FILE = {200, 300, 400};
  private static final String CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

  enum Kind {
    NORMAL,
    EMPTY,
    CORRUPT
  }

  record Sample(String key, byte[] content, int records, Kind kind) {
    /** Records of this file that the flow's write step fails. */
    int failingRecords() {
      return records / 7;
    }
  }

  private ByteBudgetData() {}

  /**
   * {@code normalFiles} normal files plus one empty and one corrupt file. {@code batch} makes the keys
   * unique, so a second send does not overwrite the first.
   */
  static List<Sample> samples(int normalFiles, String batch) {
    List<Sample> samples = new ArrayList<>();
    for (int i = 0; i < normalFiles; i++) {
      int records = RECORDS_PER_FILE[i % RECORDS_PER_FILE.length];
      samples.add(
          new Sample("data-" + batch + "-" + i + ".avro", avro(records, i), records, Kind.NORMAL));
    }
    samples.add(new Sample("empty-" + batch + ".avro", avro(0, 0), 0, Kind.EMPTY));
    byte[] junk = new byte[5000];
    new Random(42).nextBytes(junk);
    samples.add(new Sample("corrupt-" + batch + ".avro", junk, 0, Kind.CORRUPT));
    return samples;
  }

  /** One normal file with this many records. */
  static Sample normal(String key, int records, long seed) {
    return new Sample(key, avro(records, seed), records, Kind.NORMAL);
  }

  /** The sample that is the empty Avro file and the one that is not Avro, for a batch id. */
  static List<Sample> oddFiles(String batch) {
    List<Sample> all = samples(0, batch);
    return all;
  }

  /** A file with this many records, the same bytes for the same arguments. */
  static byte[] avro(int records, long seed) {
    Random random = new Random(seed);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(SCHEMA))) {
      writer.create(SCHEMA, out);
      for (int i = 0; i < records; i++) {
        GenericRecord record = new GenericData.Record(SCHEMA);
        record.put("id", (long) i);
        record.put("number_to_multiply", i + 1);
        StringBuilder payload = new StringBuilder(PAYLOAD_CHARS);
        for (int c = 0; c < PAYLOAD_CHARS; c++) {
          payload.append(CHARS.charAt(random.nextInt(CHARS.length())));
        }
        record.put("payload", payload.toString());
        writer.append(record);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out.toByteArray();
  }
}
