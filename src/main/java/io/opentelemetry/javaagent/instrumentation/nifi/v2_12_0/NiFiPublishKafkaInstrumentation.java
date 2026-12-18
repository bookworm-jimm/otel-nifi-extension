/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.context.Scope;
import io.opentelemetry.javaagent.extension.instrumentation.TypeInstrumentation;
import io.opentelemetry.javaagent.extension.instrumentation.TypeTransformer;
import io.opentelemetry.javaagent.extension.matcher.AgentElementMatchers;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.matcher.ElementMatcher;
import org.apache.nifi.flowfile.FlowFile;

import static io.opentelemetry.javaagent.extension.matcher.AgentElementMatchers.hasClassesNamed;
import static net.bytebuddy.matcher.ElementMatchers.isPrivate;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArgument;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * PublishKafka (NiFi 2.x) publishes one flow file at a time in {@code publishFlowFile}, on the processor's thread. While
 * it does, the trace context of the flow file is the current context, so the record gets it in its headers.
 */
public class NiFiPublishKafkaInstrumentation implements TypeInstrumentation {
  private static final String PUBLISH_KAFKA = "org.apache.nifi.kafka.processors.PublishKafka";

  @Override
  public ElementMatcher<ClassLoader> classLoaderOptimization() {
    return hasClassesNamed(PUBLISH_KAFKA);
  }

  @Override
  public ElementMatcher<TypeDescription> typeMatcher() {
    return AgentElementMatchers.hasSuperType(named(PUBLISH_KAFKA));
  }

  @Override
  public void transform(TypeTransformer typeTransformer) {
    typeTransformer.applyAdviceToMethod(
        named("publishFlowFile")
            .and(takesArguments(4))
            .and(takesArgument(2, FlowFile.class))
            .and(isPrivate()),
        NiFiPublishKafkaInstrumentation.class.getName() + "$PublishFlowFileAdvice");
  }

  @SuppressWarnings("unused")
  public static class PublishFlowFileAdvice {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static Scope onEnter(@Advice.Argument(2) FlowFile flowFile) {
      return PublishKafkaSingletons.makeFlowFileContextCurrent(flowFile);
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class, suppress = Throwable.class)
    public static void onExit(@Advice.Enter Scope scope) {
      if (scope != null) {
        scope.close();
      }
    }
  }
}
