package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.javaagent.bootstrap.Java8BytecodeBridge;
import org.apache.nifi.flowfile.FlowFile;

public final class PublishKafkaSingletons {
  private PublishKafkaSingletons() {}

  /**
   * Makes the trace context in the attributes of the flow file the current context, so that the Kafka producer
   * (instrumented by the agent) writes it into the headers of the record it sends. Returns the scope to close when the
   * flow file is published, or null if the flow file carries no valid context.
   */
  public static Scope makeFlowFileContextCurrent(FlowFile flowFile) {
    if (flowFile == null) {
      return null;
    }
    Context extractedContext =
        GlobalOpenTelemetry.getPropagators()
            .getTextMapPropagator()
            .extract(
                Java8BytecodeBridge.rootContext(),
                flowFile.getAttributes(),
                FlowFileAttributesTextMapGetter.INSTANCE);
    if (!Span.fromContext(extractedContext).getSpanContext().isValid()) {
      return null;
    }
    return extractedContext.makeCurrent();
  }
}
