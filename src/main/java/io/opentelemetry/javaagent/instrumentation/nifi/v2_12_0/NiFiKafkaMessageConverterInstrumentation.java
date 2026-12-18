/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.javaagent.extension.instrumentation.TypeInstrumentation;
import io.opentelemetry.javaagent.extension.instrumentation.TypeTransformer;
import io.opentelemetry.javaagent.extension.matcher.AgentElementMatchers;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.matcher.ElementMatcher;
import org.apache.nifi.kafka.service.api.record.ByteRecord;
import org.apache.nifi.processor.ProcessSession;

import java.util.Iterator;

import static io.opentelemetry.javaagent.extension.matcher.AgentElementMatchers.hasClassesNamed;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArgument;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * ConsumeKafka (NiFi 2.x) builds flow files from the polled records in a {@code KafkaMessageConverter}, one flow file
 * per record or one per bundle of records, and transfers them. Wraps the record iterator so that the trace context in
 * the headers of each record reaches the flow file span, see {@link ConsumeKafkaSingletons}.
 */
public class NiFiKafkaMessageConverterInstrumentation implements TypeInstrumentation {
  private static final String CONVERTER = "org.apache.nifi.kafka.processors.consumer.convert.KafkaMessageConverter";

  @Override
  public ElementMatcher<ClassLoader> classLoaderOptimization() {
    return hasClassesNamed(CONVERTER);
  }

  @Override
  public ElementMatcher<TypeDescription> typeMatcher() {
    return AgentElementMatchers.hasSuperType(named(CONVERTER));
  }

  @Override
  public void transform(TypeTransformer typeTransformer) {
    typeTransformer.applyAdviceToMethod(
        named("toFlowFiles")
            .and(takesArguments(2))
            .and(takesArgument(0, ProcessSession.class))
            .and(takesArgument(1, Iterator.class)),
        NiFiKafkaMessageConverterInstrumentation.class.getName() + "$ToFlowFilesAdvice");
  }

  @SuppressWarnings("unused")
  public static class ToFlowFilesAdvice {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static void onEnter(@Advice.Argument(value = 1, readOnly = false) Iterator<ByteRecord> records) {
      records = ConsumeKafkaSingletons.track(records);
    }

    /** Contexts that no flow file took (an exception, or a converter that creates its flow file first) must not reach a later one. */
    @Advice.OnMethodExit(onThrowable = Throwable.class, suppress = Throwable.class)
    public static void onExit() {
      ExternalContextTracker.clear();
    }
  }
}
