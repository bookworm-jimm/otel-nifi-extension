package io.opentelemetry.javaagent.instrumentation.nifi.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.OptionalDouble;

/** Instant queries against the Prometheus of docker/compose.yml. */
final class PrometheusClient {
  private final URI base;
  private final HttpClient http = HttpClient.newHttpClient();
  private final ObjectMapper json = new ObjectMapper();

  PrometheusClient(URI base) {
    this.base = base;
  }

  /** The value of the first series that the query returns, or empty when there is none. */
  OptionalDouble value(String query) {
    try {
      HttpRequest request =
          HttpRequest.newBuilder(
                  base.resolve(
                      "/api/v1/query?query=" + URLEncoder.encode(query, StandardCharsets.UTF_8)))
              .build();
      HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        throw new IllegalStateException("Prometheus " + response.statusCode() + ": " + response.body());
      }
      JsonNode result = json.readTree(response.body()).path("data").path("result");
      return result.isEmpty()
          ? OptionalDouble.empty()
          : OptionalDouble.of(result.get(0).path("value").get(1).asDouble());
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
