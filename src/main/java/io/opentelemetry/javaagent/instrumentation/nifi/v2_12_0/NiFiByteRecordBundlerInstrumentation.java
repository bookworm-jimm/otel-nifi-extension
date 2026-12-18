/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.javaagent.extension.instrumentation.TypeInstrumentation;
import io.opentelemetry.javaagent.extension.instrumentation.TypeTransformer;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.matcher.ElementMatcher;
import org.apache.nifi.kafka.processors.consumer.bundle.BundleKey;
import org.apache.nifi.kafka.processors.consumer.bundle.BundleValue;
import org.apache.nifi.kafka.service.api.record.ByteRecord;

import java.util.Map;

import static io.opentelemetry.javaagent.extension.matcher.AgentElementMatchers.hasClassesNamed;
import static net.bytebuddy.matcher.ElementMatchers.isPrivate;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.namedOneOf;
import static net.bytebuddy.matcher.ElementMatchers.takesArgument;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * ConsumeKafka with Processing Strategy DEMARCATOR merges the records of a topic partition (and key) into one record
 * that keeps only the headers of the first. This keeps the trace contexts of all merged records, see {@link
 * ConsumeKafkaSingletons}.
 */
public class NiFiByteRecordBundlerInstrumentation implements TypeInstrumentation {
  private static final String BUNDLER = "org.apache.nifi.kafka.processors.consumer.bundle.ByteRecordBundler";

  @Override
  public ElementMatcher<ClassLoader> classLoaderOptimization() {
    return hasClassesNamed(BUNDLER);
  }

  @Override
  public ElementMatcher<TypeDescription> typeMatcher() {
    return named(BUNDLER);
  }

  @Override
  public void transform(TypeTransformer typeTransformer) {
    // update(bundles, record, key) adds a record to an existing bundle, create(bundles, record, key) starts one.
    // The argument type is matched by name: this code runs in the agent's class loader, which cannot see the classes of
    // NiFi's NARs (only the advice below, which is inlined into the instrumented class, may use them).
    typeTransformer.applyAdviceToMethod(
        namedOneOf("update", "create")
            .and(takesArguments(3))
            .and(takesArgument(1, named("org.apache.nifi.kafka.service.api.record.ByteRecord")))
            .and(isPrivate()),
        NiFiByteRecordBundlerInstrumentation.class.getName() + "$AddRecordAdvice");
    // toByteRecord(key, value) makes the merged record of a finished bundle
    typeTransformer.applyAdviceToMethod(
        named("toByteRecord").and(takesArguments(2)).and(isPrivate()),
        NiFiByteRecordBundlerInstrumentation.class.getName() + "$MergedRecordAdvice");
  }

  @SuppressWarnings("unused")
  public static class AddRecordAdvice {
    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void onExit(
        @Advice.Argument(0) Map<BundleKey, BundleValue> bundles,
        @Advice.Argument(1) ByteRecord record,
        @Advice.Argument(2) BundleKey key) {
      ConsumeKafkaSingletons.addToBundle(bundles.get(key), record);
    }
  }

  @SuppressWarnings("unused")
  public static class MergedRecordAdvice {
    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void onExit(
        @Advice.Argument(1) BundleValue bundle, @Advice.Return ByteRecord mergedRecord) {
      ConsumeKafkaSingletons.carryOver(bundle, mergedRecord);
    }
  }
}
