package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import io.opentelemetry.instrumentation.api.util.VirtualField;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Trace contexts from outside NiFi that the span of the next flow file on this thread takes as its parent (one context)
 * or links to (several). A processor that reads from an external system (ConsumeKafka) adds the contexts of the data
 * it is about to turn into a flow file; the span of that flow file, started when the processor creates it, takes them
 * with {@link #pop}.
 *
 * <p>The contexts are kept per thread, not per {@code ProcessSession}: the session a processor works with can be a
 * wrapper (NiFi 2.x gives it a {@code FactoryRetainingProcessSession}) that is not the object the flow file span is
 * started from. A processor's work on a flow file happens on one thread, in order.
 */
public class ExternalContextTracker {
  @SuppressWarnings("rawtypes")
  private static final VirtualField<Thread, List> contextMap =
          VirtualField.find(Thread.class, List.class);

  private ExternalContextTracker() {}

  /**
   * Adds the valid contexts that this thread does not have pending yet (the same span context counts once).
   */
  @SuppressWarnings("unchecked")
  public static void add(List<Context> contexts) {
    if (contexts.isEmpty()) {
      return;
    }
    Thread thread = Thread.currentThread();
    List<Context> saved = (List<Context>) contextMap.get(thread);
    List<Context> merged = saved == null ? new ArrayList<>() : new ArrayList<>(saved);
    Set<SpanContext> seen = new HashSet<>();
    for (Context context : merged) {
      seen.add(Span.fromContext(context).getSpanContext());
    }
    for (Context context : contexts) {
      SpanContext spanContext = Span.fromContext(context).getSpanContext();
      if (spanContext.isValid() && seen.add(spanContext)) {
        merged.add(context);
      }
    }
    contextMap.set(thread, merged);
  }

  /**
   * The pending contexts of this thread, which are then cleared, or {@code defaultContexts} if there are none.
   */
  @SuppressWarnings("unchecked")
  public static List<Context> pop(List<Context> defaultContexts) {
    Thread thread = Thread.currentThread();
    List<Context> saved = (List<Context>) contextMap.get(thread);
    contextMap.set(thread, null);
    if (saved == null || saved.isEmpty()) {
      return defaultContexts;
    }
    return saved;
  }

  /** Drops the pending contexts of this thread. */
  public static void clear() {
    contextMap.set(Thread.currentThread(), null);
  }
}
