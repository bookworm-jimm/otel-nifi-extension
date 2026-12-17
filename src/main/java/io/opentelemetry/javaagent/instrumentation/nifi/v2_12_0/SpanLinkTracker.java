package io.opentelemetry.javaagent.instrumentation.nifi.v2_12_0;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

public class SpanLinkTracker {
    // Not a VirtualField: Span is an OpenTelemetry API type that the agent itself uses, and the
    // agent cannot add a field to it ("VirtualField not found" at runtime).
    private static final Map<Span, Set<SpanContext>> spanLinkMap =
            Collections.synchronizedMap(new WeakHashMap<>());

    private static final Logger logger = Logger.getLogger(SpanLinkTracker.class.getName());

    private SpanLinkTracker() {}

    public static void addLink(Span span, SpanContext linkContext) {
        if (span == null || linkContext == null) {
            logger.warning("Span or Link is null");
            return;
        }

        Set<SpanContext> links = spanLinkMap.computeIfAbsent(span, key -> ConcurrentHashMap.newKeySet());

        if (links.add(linkContext)) {
            span.addLink(linkContext);
            logger.fine("Link added to span");
        } else {
            logger.fine("Duplicate link ignored");
        }
    }
}
