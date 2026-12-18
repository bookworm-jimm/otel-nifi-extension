/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.context.propagation.TextMapGetter;
import org.apache.nifi.kafka.service.api.header.RecordHeader;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads propagation fields from the headers of a Kafka record as NiFi's ConsumeKafka sees them
 * ({@code ByteRecord.getHeaders()}). The processors NAR has no Kafka client classes, so this works on NiFi's own
 * {@link RecordHeader} and not on Kafka's {@code Headers}.
 */
enum ByteRecordHeadersGetter implements TextMapGetter<List<RecordHeader>> {
  INSTANCE;

  @Override
  public Iterable<String> keys(@Nullable List<RecordHeader> carrier) {
    List<String> keys = new ArrayList<>();
    if (carrier != null) {
      for (RecordHeader header : carrier) {
        keys.add(header.key());
      }
    }
    return keys;
  }

  /** The value of the last header with that key, as Kafka's {@code Headers.lastHeader} does. */
  @Override
  @Nullable
  public String get(@Nullable List<RecordHeader> carrier, String key) {
    if (carrier == null) {
      return null;
    }
    for (int i = carrier.size() - 1; i >= 0; i--) {
      RecordHeader header = carrier.get(i);
      if (key.equals(header.key())) {
        byte[] value = header.value();
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
      }
    }
    return null;
  }
}
