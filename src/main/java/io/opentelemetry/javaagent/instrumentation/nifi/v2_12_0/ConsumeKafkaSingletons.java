package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import io.opentelemetry.instrumentation.api.util.VirtualField;
import io.opentelemetry.javaagent.bootstrap.Java8BytecodeBridge;
import org.apache.nifi.kafka.processors.consumer.bundle.BundleValue;
import org.apache.nifi.kafka.service.api.record.ByteRecord;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Trace context of the records ConsumeKafka turns into flow files.
 *
 * <p>The converters ({@code KafkaMessageConverter.toFlowFiles}) read the records from an iterator, create a flow file
 * for each and transfer it. {@link #track} wraps that iterator: when the converter takes a record, the contexts in its
 * headers are added to the thread ({@link ExternalContextTracker}), and the span of the flow file, started when the
 * converter creates it right after, takes them from there (one context: parent, several: links). That only works for
 * converters that create the flow file after reading its record(s): with Processing Strategy RECORD the flow file
 * is created before its records are read, so those records' contexts are not used (not covered by a test).
 *
 * <p>With Processing Strategy DEMARCATOR the records of a topic partition are first merged by
 * {@code ByteRecordBundler} into one record that keeps only the headers of the first one. So the contexts of all merged
 * records are collected on the bundle while it grows ({@link #addToBundle}) and move to the merged record
 * ({@link #carryOver}), where {@link #contextsOf} finds them.
 */
public final class ConsumeKafkaSingletons {
  @SuppressWarnings("rawtypes")
  private static final VirtualField<ByteRecord, List> mergedRecordContexts =
      VirtualField.find(ByteRecord.class, List.class);

  @SuppressWarnings("rawtypes")
  private static final VirtualField<BundleValue, List> bundleContexts =
      VirtualField.find(BundleValue.class, List.class);

  private ConsumeKafkaSingletons() {}

  public static Iterator<ByteRecord> track(Iterator<ByteRecord> records) {
    return new ContextTrackingIterator(records);
  }

  /** Remembers the contexts of {@code record} on the bundle it was added to. */
  @SuppressWarnings("unchecked")
  public static void addToBundle(BundleValue bundle, ByteRecord record) {
    if (bundle == null || record == null) {
      return;
    }
    List<Context> saved = bundleContexts.get(bundle);
    List<Context> merged = saved == null ? new ArrayList<>() : saved;
    addDistinct(merged, contextsOf(record));
    bundleContexts.set(bundle, merged);
  }

  /** Moves the contexts of a finished bundle to the record made from it. */
  @SuppressWarnings("unchecked")
  public static void carryOver(BundleValue bundle, ByteRecord mergedRecord) {
    if (bundle == null || mergedRecord == null) {
      return;
    }
    List<Context> contexts = bundleContexts.get(bundle);
    if (contexts != null) {
      mergedRecordContexts.set(mergedRecord, new ArrayList<>(contexts));
    }
  }

  /** The valid contexts of a record: those carried over from bundling, else those in its own headers. */
  @SuppressWarnings("unchecked")
  static List<Context> contextsOf(ByteRecord record) {
    List<Context> carried = mergedRecordContexts.get(record);
    if (carried != null) {
      return carried;
    }
    Context context =
        GlobalOpenTelemetry.getPropagators()
            .getTextMapPropagator()
            .extract(
                // using root context because we want only the extracted context if exists
                Java8BytecodeBridge.rootContext(), record.getHeaders(), ByteRecordHeadersGetter.INSTANCE);
    if (Span.fromContext(context).getSpanContext().isValid()) {
      return Collections.singletonList(context);
    }
    return Collections.emptyList();
  }

  static void addDistinct(List<Context> target, List<Context> contexts) {
    Set<SpanContext> seen = new HashSet<>();
    for (Context context : target) {
      seen.add(Span.fromContext(context).getSpanContext());
    }
    for (Context context : contexts) {
      if (seen.add(Span.fromContext(context).getSpanContext())) {
        target.add(context);
      }
    }
  }

  private static final class ContextTrackingIterator implements Iterator<ByteRecord> {
    private final Iterator<ByteRecord> records;

    ContextTrackingIterator(Iterator<ByteRecord> records) {
      this.records = records;
    }

    @Override
    public boolean hasNext() {
      return records.hasNext();
    }

    @Override
    public ByteRecord next() {
      ByteRecord record = records.next();
      ExternalContextTracker.add(contextsOf(record));
      return record;
    }
  }
}
