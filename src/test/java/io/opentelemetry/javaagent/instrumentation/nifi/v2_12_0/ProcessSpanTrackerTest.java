package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanProcessor;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.processor.ProcessSession;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The extension makes the span of every flow file the current span (a {@link Scope}) when the flow
 * file is created or read in a session, and {@link ProcessSpanTracker#close} ends them when the
 * session is committed. Scopes have to be closed in the reverse order they were opened. Otherwise
 * the thread keeps one of the flow file spans as its current context for good, and whatever the
 * thread does next (for example starting a ListenHTTP server) inherits it.
 */
class ProcessSpanTrackerTest {

  // A tracer provider without a span processor hands out no-op tracers, so it gets one that does nothing.
  private final Tracer tracer =
      SdkTracerProvider.builder().addSpanProcessor(new NoopProcessor()).build().get("test");

  @BeforeEach
  void startFromTheRootContext() {
    // a failing test must not leave its stale context to the next one (all run on the same thread)
    Context.root().makeCurrent();
  }

  @Test
  void closingASessionWithSeveralFlowFilesLeavesNoContextOnTheThread() {
    ProcessSession session = session();
    List<Span> spans = startSpans(session, 10); // like a ListS3 that lists 10 objects in one run

    ProcessSpanTracker.close(session);

    assertThat(Context.current()).isSameAs(Context.root());
    assertThat(spans).noneMatch(Span::isRecording); // all ended
  }

  @Test
  void spansMigratedToAnotherSessionAreClosedInReverseOrderToo() {
    ProcessSession oldSession = session();
    ProcessSession newSession = session();
    List<FlowFile> flowFiles = new ArrayList<>();
    List<Span> spans = startSpans(oldSession, 10, flowFiles);

    ProcessSpanTracker.migrate(oldSession, newSession, flowFiles);
    ProcessSpanTracker.close(newSession);

    assertThat(Context.current()).isSameAs(Context.root());
    assertThat(spans).noneMatch(Span::isRecording);
  }

  @Test
  void closingASessionDoesNotTouchTheSpansOfAnotherSession() {
    ProcessSession other = session();
    FlowFile otherFlowFile = flowFile("other");
    Span otherSpan = tracer.spanBuilder("other").startSpan();
    ProcessSpanTracker.set(other, otherFlowFile, otherSpan, otherSpan.makeCurrent());

    ProcessSession session = session();
    startSpans(session, 3);
    ProcessSpanTracker.close(session);

    assertThat(otherSpan.isRecording()).isTrue();
    assertThat(ProcessSpanTracker.getSpan(other, otherFlowFile)).isSameAs(otherSpan);
  }

  /** Like startFileHandlingSpan: each flow file gets a span that becomes the current span. */
  private List<Span> startSpans(ProcessSession session, int count) {
    return startSpans(session, count, new ArrayList<>());
  }

  private List<Span> startSpans(ProcessSession session, int count, Collection<FlowFile> flowFiles) {
    List<Span> spans = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      FlowFile flowFile = flowFile("flow-file-" + i);
      Span span = tracer.spanBuilder("span-" + i).startSpan();
      Scope scope = span.makeCurrent();
      ProcessSpanTracker.set(session, flowFile, span, scope);
      flowFiles.add(flowFile);
      spans.add(span);
    }
    return spans;
  }

  private static final class NoopProcessor implements SpanProcessor {
    @Override
    public void onStart(Context parentContext, ReadWriteSpan span) {}

    @Override
    public boolean isStartRequired() {
      return true;
    }

    @Override
    public void onEnd(ReadableSpan span) {}

    @Override
    public boolean isEndRequired() {
      return true;
    }
  }

  private static ProcessSession session() {
    return proxy(ProcessSession.class, (proxy, method, args) -> null);
  }

  private static FlowFile flowFile(String uuid) {
    return proxy(
        FlowFile.class,
        (proxy, method, args) ->
            method.getName().equals("getAttribute") && CoreAttributes.UUID.key().equals(args[0])
                ? uuid
                : null);
  }

  @SuppressWarnings("unchecked")
  private static <T> T proxy(Class<T> type, InvocationHandler handler) {
    return (T)
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              if (method.getDeclaringClass() == Object.class) {
                switch (method.getName()) {
                  case "hashCode":
                    return System.identityHashCode(proxy);
                  case "equals":
                    return proxy == args[0];
                  default:
                    return type.getSimpleName() + "@" + System.identityHashCode(proxy);
                }
              }
              return handler.invoke(proxy, method, args);
            });
  }
}
