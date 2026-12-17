package io.opentelemetry.javaagent.instrumentation.nifi.itprocessor;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.Validator;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;


/**
 * Stand-in for a custom processor that handles an object whose producer stored its W3C trace context
 * ({@code traceparent}, {@code tracestate}) in the object's metadata. NiFi's ListS3 turns that
 * metadata into flow file attributes named {@code s3.user.metadata.<key>}.
 *
 * <p>For each flow file it starts a span whose parent is the context from those attributes and
 * which links to the span that handed the flow file over (the context in the plain {@code
 * traceparent} attribute that the OpenTelemetry extension for NiFi sets when a processor transfers a
 * flow file), so both traces stay connected. It then writes the context of its own span to the plain
 * {@code traceparent} and {@code tracestate} attributes, so the spans of the processors after it
 * are in the producer's trace.
 *
 * <p>The processor has to be named with {@code NoOTEL}: the extension would otherwise start a span
 * of its own for the flow file and overwrite {@code traceparent} with it when the flow file is
 * transferred.
 */
@Tags({"opentelemetry", "tracing", "test"})
@CapabilityDescription(
    "Starts a span in the trace given by traceparent/tracestate flow file attributes and links it"
        + " to the span of the previous processor.")
public class ContinueTraceFromAttributes extends AbstractProcessor {
  static final PropertyDescriptor ATTRIBUTE_PREFIX =
      new PropertyDescriptor.Builder()
          .name("Trace Context Attribute Prefix")
          .description(
              "Prefix of the attributes that hold traceparent and tracestate (S3 user metadata:"
                  + " s3.user.metadata.)")
          .required(true)
          .defaultValue("s3.user.metadata.")
          .addValidator(Validator.VALID)
          .build();

  static final PropertyDescriptor SPAN_NAME =
      new PropertyDescriptor.Builder()
          .name("Span Name")
          .required(true)
          .defaultValue("Process S3 Object")
          .addValidator(Validator.VALID)
          .build();

  static final Relationship SUCCESS = new Relationship.Builder().name("success").build();

  @Override
  protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
    return Collections.unmodifiableList(Arrays.asList(ATTRIBUTE_PREFIX, SPAN_NAME));
  }

  @Override
  public Set<Relationship> getRelationships() {
    return Collections.singleton(SUCCESS);
  }

  @Override
  public void onTrigger(ProcessContext context, ProcessSession session) throws ProcessException {
    FlowFile flowFile = session.get();
    if (flowFile == null) {
      return;
    }
    String prefix = context.getProperty(ATTRIBUTE_PREFIX).getValue();
    Map<String, String> attributes = flowFile.getAttributes();
    TextMapPropagator propagator = GlobalOpenTelemetry.getPropagators().getTextMapPropagator();

    // the producer's context, from the object metadata
    Context producer = propagator.extract(Context.root(), attributes, new Getter(prefix));
    // the span that handed this flow file over (set by the OpenTelemetry extension for NiFi)
    SpanContext previous =
        Span.fromContext(propagator.extract(Context.root(), attributes, new Getter("")))
            .getSpanContext();

    Tracer tracer = GlobalOpenTelemetry.getTracer("nifi-it-processor");
    SpanBuilder builder =
        tracer
            .spanBuilder(context.getProperty(SPAN_NAME).getValue())
            .setSpanKind(SpanKind.CONSUMER)
            .setParent(producer);
    if (previous.isValid()) {
      builder.addLink(previous);
    }
    Span span = builder.startSpan();
    Map<String, String> next = new HashMap<>();
    try (Scope ignored = span.makeCurrent()) {
      span.setAttribute("s3.object.key", String.valueOf(attributes.get("filename")));
      propagator.inject(Context.root().with(span), next, MapSetter.INSTANCE);
    } finally {
      span.end();
    }
    session.transfer(session.putAllAttributes(flowFile, next), SUCCESS);
  }

  private enum MapSetter implements TextMapSetter<Map<String, String>> {
    INSTANCE;

    @Override
    public void set(Map<String, String> carrier, String key, String value) {
      carrier.put(key, value);
    }
  }

  /** Reads {@code <prefix><key>} from the flow file attributes. */
  private static final class Getter implements TextMapGetter<Map<String, String>> {
    private final String prefix;

    Getter(String prefix) {
      this.prefix = prefix;
    }

    @Override
    public Iterable<String> keys(Map<String, String> carrier) {
      return carrier.keySet();
    }

    @Override
    public String get(Map<String, String> carrier, String key) {
      return carrier == null ? null : carrier.get(prefix + key);
    }
  }
}
