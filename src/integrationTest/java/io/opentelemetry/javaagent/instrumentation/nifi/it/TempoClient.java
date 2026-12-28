package io.opentelemetry.javaagent.instrumentation.nifi.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Reads traces back from Tempo's HTTP API. */
final class TempoClient {
  record Link(String traceId, String spanId) {}

  record Span(
      String traceId,
      String spanId,
      String parentSpanId,
      String name,
      String traceState,
      String serviceName,
      Map<String, String> attributes,
      List<Link> links) {}

  private static final ObjectMapper JSON = new ObjectMapper();
  private final HttpClient http = HttpClient.newHttpClient();
  private final URI base;

  TempoClient(URI base) {
    this.base = base;
  }

  boolean isReady() {
    try {
      return get("/ready").statusCode() == 200;
    } catch (RuntimeException e) {
      return false;
    }
  }

  /** Trace IDs of traces from the last hour that match a TraceQL query. */
  List<String> search(String traceQl) {
    long end = Instant.now().getEpochSecond() + 60;
    long start = end - 3600;
    HttpResponse<String> response =
        get(
            "/api/search?limit=50&start=" + start + "&end=" + end + "&q="
                + URLEncoder.encode(traceQl, StandardCharsets.UTF_8));
    if (response.statusCode() != 200) {
      throw new IllegalStateException("Tempo search failed: " + response.body());
    }
    List<String> ids = new ArrayList<>();
    for (JsonNode trace : parse(response.body()).path("traces")) {
      ids.add(trace.get("traceID").asText());
    }
    return ids;
  }

  /** All spans Tempo has for the trace; empty if the trace is not known (yet). */
  List<Span> spans(String traceId) {
    HttpResponse<String> response = get("/api/traces/" + traceId);
    if (response.statusCode() == 404) {
      return List.of();
    }
    if (response.statusCode() != 200) {
      throw new IllegalStateException("Tempo trace lookup failed: " + response.body());
    }
    List<Span> spans = new ArrayList<>();
    for (JsonNode batch : parse(response.body()).path("batches")) {
      String service = "";
      for (JsonNode attribute : batch.path("resource").path("attributes")) {
        if (attribute.path("key").asText().equals("service.name")) {
          service = attributeValue(attribute);
        }
      }
      JsonNode scopes =
          batch.has("scopeSpans") ? batch.get("scopeSpans") : batch.path("instrumentationLibrarySpans");
      for (JsonNode scope : scopes) {
        for (JsonNode span : scope.path("spans")) {
          Map<String, String> attributes = new TreeMap<>();
          for (JsonNode attribute : span.path("attributes")) {
            attributes.put(attribute.get("key").asText(), attributeValue(attribute));
          }
          List<Link> links = new ArrayList<>();
          for (JsonNode link : span.path("links")) {
            links.add(new Link(hexId(link.path("traceId").asText()), hexId(link.path("spanId").asText())));
          }
          spans.add(
              new Span(
                  hexId(span.path("traceId").asText(traceId)),
                  hexId(span.path("spanId").asText()),
                  hexId(span.path("parentSpanId").asText()),
                  span.path("name").asText(),
                  span.path("traceState").asText(),
                  service,
                  attributes,
                  links));
        }
      }
    }
    return spans;
  }

  private static String attributeValue(JsonNode attribute) {
    JsonNode value = attribute.path("value");
    return value.elements().hasNext() ? value.elements().next().asText() : "";
  }

  /** Tempo's JSON may return IDs as base64 (protobuf JSON) or as hex. Always return hex. */
  private static String hexId(String id) {
    if (id.isEmpty() || id.matches("[0-9a-fA-F]{16}|[0-9a-fA-F]{32}")) {
      return id.toLowerCase();
    }
    return HexFormat.of().formatHex(Base64.getDecoder().decode(id));
  }

  private JsonNode parse(String body) {
    try {
      return JSON.readTree(body);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private HttpResponse<String> get(String path) {
    try {
      return http.send(
          HttpRequest.newBuilder(base.resolve(path)).GET().build(),
          HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
