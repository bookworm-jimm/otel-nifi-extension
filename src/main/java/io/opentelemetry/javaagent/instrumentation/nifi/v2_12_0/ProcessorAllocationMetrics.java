/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.Meter;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.nifi.connectable.Connectable;
import org.apache.nifi.connectable.ConnectableType;
import org.apache.nifi.groups.ProcessGroup;

/**
 * Heap allocated by each processor, measured around {@code Connectable.onTrigger}.
 *
 * <p>The JVM does not account heap per component. A trigger runs on one thread, so the bytes that
 * thread allocated between entering and leaving {@code onTrigger} (HotSpot's per-thread allocation
 * counter, exact and cheap on the current thread) belong to that processor. This is allocation, not
 * live heap: garbage counts. Allocation on threads a processor starts itself is not counted.
 *
 * <ul>
 *   <li>{@code nifi.processor.allocated}: counter of the bytes allocated inside triggers.
 *   <li>{@code nifi.processor.trigger.allocated}: histogram of the bytes allocated by one trigger.
 *   <li>{@code nifi.processor.working_set}: gauge, per processor, of the most bytes that one
 *       trigger had allocated at any moment since the last export, counting the triggers still
 *       running (0 when idle). For a trigger that holds its data in memory this is close to the
 *       memory it holds. Most triggers are shorter than the export interval, so the peak of the
 *       finished ones is kept: sampling only the running ones would nearly always read 0.
 * </ul>
 */
public final class ProcessorAllocationMetrics {
  private static final AttributeKey<String> PROCESSOR_ID = AttributeKey.stringKey("nifi.processor.id");
  private static final AttributeKey<String> PROCESSOR_NAME =
      AttributeKey.stringKey("nifi.processor.name");
  private static final AttributeKey<String> PROCESSOR_TYPE =
      AttributeKey.stringKey("nifi.processor.type");
  private static final AttributeKey<String> GROUP_ID = AttributeKey.stringKey("nifi.process_group.id");
  private static final AttributeKey<String> GROUP_NAME =
      AttributeKey.stringKey("nifi.process_group.name");

  // 1 KB to 4 GB, in steps of 4
  private static final List<Double> TRIGGER_BUCKETS =
      Arrays.asList(
          1024.0,
          16_384.0,
          65_536.0,
          262_144.0,
          1_048_576.0,
          4_194_304.0,
          16_777_216.0,
          67_108_864.0,
          268_435_456.0,
          1_073_741_824.0,
          4_294_967_296.0);

  // com.sun.management.ThreadMXBean.getCurrentThreadAllocatedBytes() and getThreadAllocatedBytes(long). Called
  // through method handles: the muzzle check cannot read the JDK's own com.sun.* classes.
  private static final MethodHandle currentThreadAllocatedBytes;
  private static final MethodHandle threadAllocatedBytes;

  static {
    try {
      Object bean = ManagementFactory.getThreadMXBean();
      Class<?> type = Class.forName("com.sun.management.ThreadMXBean");
      MethodHandles.Lookup lookup = MethodHandles.publicLookup();
      currentThreadAllocatedBytes =
          lookup
              .findVirtual(type, "getCurrentThreadAllocatedBytes", MethodType.methodType(long.class))
              .bindTo(bean);
      threadAllocatedBytes =
          lookup
              .findVirtual(
                  type, "getThreadAllocatedBytes", MethodType.methodType(long.class, long.class))
              .bindTo(bean);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static long currentThreadAllocatedBytes() {
    try {
      return (long) currentThreadAllocatedBytes.invokeExact();
    } catch (Throwable e) {
      throw new IllegalStateException(e);
    }
  }

  /** -1 when the thread has ended. */
  private static long threadAllocatedBytes(long threadId) {
    try {
      return (long) threadAllocatedBytes.invokeExact(threadId);
    } catch (Throwable e) {
      throw new IllegalStateException(e);
    }
  }

  /** The trigger that a thread is running. */
  private static final class Frame {
    final long threadId;
    final Attributes attributes;
    final long startBytes;
    int depth = 1;

    Frame(long threadId, Attributes attributes, long startBytes) {
      this.threadId = threadId;
      this.attributes = attributes;
      this.startBytes = startBytes;
    }
  }

  private static final class Described {
    final String name;
    final Attributes attributes;

    Described(String name, Attributes attributes) {
      this.name = name;
      this.attributes = attributes;
    }
  }

  private static final Map<Long, Frame> running = new ConcurrentHashMap<>();
  // every processor seen so far, so that the gauge reports 0 for the idle ones
  private static final Map<String, Described> known = new ConcurrentHashMap<>();
  // the most that one finished trigger allocated since the gauge was last read, by processor id
  private static final Map<String, Long> finishedPeak = new ConcurrentHashMap<>();

  private static final LongCounter allocated;
  private static final LongHistogram perTrigger;

  static {
    Meter meter = GlobalOpenTelemetry.getMeter("nifi");
    allocated =
        meter
            .counterBuilder("nifi.processor.allocated")
            .setUnit("By")
            .setDescription("Heap allocated by a processor while it runs (onTrigger), garbage included")
            .build();
    perTrigger =
        meter
            .histogramBuilder("nifi.processor.trigger.allocated")
            .setUnit("By")
            .setDescription("Heap allocated by one onTrigger of a processor")
            .setExplicitBucketBoundariesAdvice(TRIGGER_BUCKETS)
            .ofLongs()
            .build();
    meter
        .gaugeBuilder("nifi.processor.working_set")
        .setUnit("By")
        .setDescription(
            "Most heap that one onTrigger of the processor had allocated since the last export, running ones included (0 when idle)")
        .ofLongs()
        .buildWithCallback(
            measurement -> {
              Map<String, Long> sums = new HashMap<>();
              for (Frame frame : running.values()) {
                long now = threadAllocatedBytes(frame.threadId);
                if (now >= 0) { // -1: the thread has ended
                  // concurrent triggers of one processor hold their memory at the same time: add them up
                  sums.merge(
                      frame.attributes.get(PROCESSOR_ID), Math.max(0, now - frame.startBytes), Long::sum);
                }
              }
              for (Map.Entry<String, Described> processor : known.entrySet()) {
                Long finished = finishedPeak.remove(processor.getKey());
                measurement.record(
                    Math.max(sums.getOrDefault(processor.getKey(), 0L), finished == null ? 0L : finished),
                    processor.getValue().attributes);
              }
            });
  }

  private ProcessorAllocationMetrics() {}

  public static void enter(Connectable connectable) {
    if (connectable.getConnectableType() != ConnectableType.PROCESSOR) {
      return;
    }
    long threadId = Thread.currentThread().threadId();
    Frame frame = running.get(threadId);
    if (frame != null) {
      // the same call seen again (an advised method calling an advised method): count it once
      frame.depth++;
      return;
    }
    Attributes attributes = attributes(connectable);
    running.put(
        threadId, new Frame(threadId, attributes, currentThreadAllocatedBytes()));
  }

  public static void exit() {
    long now = currentThreadAllocatedBytes();
    long threadId = Thread.currentThread().threadId();
    Frame frame = running.get(threadId);
    if (frame == null || --frame.depth > 0) {
      return;
    }
    running.remove(threadId);
    long bytes = Math.max(0, now - frame.startBytes);
    allocated.add(bytes, frame.attributes);
    perTrigger.record(bytes, frame.attributes);
    finishedPeak.merge(frame.attributes.get(PROCESSOR_ID), bytes, Math::max);
  }

  private static Attributes attributes(Connectable connectable) {
    String id = connectable.getIdentifier();
    String name = connectable.getName();
    Described described = known.get(id);
    if (described == null || !described.name.equals(name)) {
      ProcessGroup group = connectable.getProcessGroup();
      described =
          new Described(
              name,
              Attributes.builder()
                  .put(PROCESSOR_ID, id)
                  .put(PROCESSOR_NAME, name)
                  .put(PROCESSOR_TYPE, connectable.getComponentType())
                  .put(GROUP_ID, group == null ? "" : group.getIdentifier())
                  .put(GROUP_NAME, group == null ? "" : group.getName())
                  .build());
      known.put(id, described);
    }
    return described.attributes;
  }
}
