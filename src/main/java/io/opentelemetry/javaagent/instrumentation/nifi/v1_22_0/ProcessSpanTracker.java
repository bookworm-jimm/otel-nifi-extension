package io.opentelemetry.javaagent.instrumentation.nifi.v1_22_0;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.opentelemetry.instrumentation.api.util.VirtualField;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.processor.ProcessSession;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;


public class ProcessSpanTracker {
  public static final String SPAN_SUFFIX = "-span";
  public static final String SCOPE_SUFFIX = "-scope";
  private static final VirtualField<ProcessSession, ConcurrentHashMap<String, Object>> processMap =
      VirtualField.find(ProcessSession.class, ConcurrentHashMap.class);
  private static final Logger logger = Logger.getLogger(ProcessSpanTracker.class.getName());

  /** Counts the scopes in the order they are opened. It also orders them across sessions, see migrate. */
  private static final AtomicLong scopeSequence = new AtomicLong();

  private ProcessSpanTracker() {}

  /** A scope with its place in the order the scopes were opened. */
  private static final class OrderedScope {
    final long sequence = scopeSequence.getAndIncrement();
    final Scope scope;

    OrderedScope(Scope scope) {
      this.scope = scope;
    }
  }

  /** Call right after the scope is opened: the order of these calls is the order the scopes are closed in. */
  public static void set(ProcessSession session, FlowFile file, Span span, Scope scope) {
    String id = file.getAttribute(CoreAttributes.UUID.key());
    ConcurrentHashMap<String, Object> map = getOrCreateMap(session);
    map.put(genSpanKey(id), span);
    map.put(genScopeKey(id), new OrderedScope(scope));
  }

  private static String genSpanKey(String id) {
    return id + SPAN_SUFFIX;
  }

  private static String genScopeKey(String id) {
    return id + SCOPE_SUFFIX;
  }

  private static ConcurrentHashMap<String, Object> getOrCreateMap(
      ProcessSession session
  ) {
    ConcurrentHashMap<String, Object> map = processMap.get(session);
    if (map == null) {
      map = new ConcurrentHashMap<>();
      processMap.set(session, map);
    }
    return map;
  }

  public static Span getSpan(ProcessSession session, FlowFile file) {
    String id = file.getAttribute(CoreAttributes.UUID.key());
    ConcurrentHashMap<String, Object> map = getOrCreateMap(session);
    Object value = map.get(genSpanKey(id));
    if (!(value instanceof Span)) {
      logger.warning("trying to get non Span value: " + value);
      return null;
    }
    return (Span) value;
  }

  /**
   * Closes the scopes of the session and ends its spans.
   *
   * <p>The scopes have to be closed in the reverse order they were opened: closing a scope puts
   * back the context that was current before it was opened. In any other order the thread is left
   * with the context of one of the flow file spans, and whatever it does next inherits that trace.
   * The map has no order, so the scopes are sorted by when they were opened.
   */
  public static void close(ProcessSession session) {
    ConcurrentHashMap<String, Object> map = getOrCreateMap(session);
    List<OrderedScope> scopes = new ArrayList<>();
    List<Span> spans = new ArrayList<>();
    for (Object value : map.values()) {
      if (value instanceof OrderedScope) {
        scopes.add((OrderedScope) value);
      } else if (value instanceof Span) {
        spans.add((Span) value);
      } else {
        logger.warning("Got a non-scope/span value: " + value);
      }
    }
    map.clear();

    scopes.sort((a, b) -> Long.compare(b.sequence, a.sequence));
    for (OrderedScope orderedScope : scopes) {
      orderedScope.scope.close();
    }
    for (Span span : spans) {
      span.end();
    }
  }

  public static void migrate(ProcessSession oldSession, ProcessSession newSession,
      Collection<FlowFile> flowFiles) {
    ConcurrentHashMap<String, Object> oldMap = getOrCreateMap(oldSession);
    ConcurrentHashMap<String, Object> newMap = getOrCreateMap(newSession);
    for (FlowFile file : flowFiles) {
      String id = file.getAttribute(CoreAttributes.UUID.key());
      String spanId = genSpanKey(id);
      if (oldMap.containsKey(spanId)) {
        newMap.put(spanId, oldMap.remove(spanId));
      }
      String scopeId = genScopeKey(id);
      if (oldMap.containsKey(scopeId)) {
        newMap.put(scopeId, oldMap.remove(scopeId));
      }
    }
  }
}
