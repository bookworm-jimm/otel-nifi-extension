package io.opentelemetry.javaagent.instrumentation.nifi.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

/** Minimal NiFi REST API client: builds and runs small flows. */
final class NiFiClient {
  record Processor(String id, String name, String type) {}

  private static final ObjectMapper JSON = new ObjectMapper();
  private final HttpClient http = HttpClient.newHttpClient();
  private final URI base;

  NiFiClient(URI base) {
    this.base = base;
  }

  boolean isUp() {
    try {
      return send("GET", "/nifi-api/flow/about", null).statusCode() == 200;
    } catch (RuntimeException e) {
      return false;
    }
  }

  String rootGroupId() {
    return call("GET", "/nifi-api/process-groups/root", null).get("id").asText();
  }

  String createProcessGroup(String parentId, String name) {
    return call(
            "POST",
            "/nifi-api/process-groups/" + parentId + "/process-groups",
            Map.of(
                "revision", Map.of("version", 0),
                "component", Map.of("name", name, "position", Map.of("x", 0, "y", 0))))
        .get("id")
        .asText();
  }

  Processor createProcessor(
      String groupId,
      String type,
      String name,
      Map<String, String> properties,
      List<String> autoTerminate,
      String schedulingPeriod) {
    JsonNode created =
        call(
            "POST",
            "/nifi-api/process-groups/" + groupId + "/processors",
            Map.of(
                "revision", Map.of("version", 0),
                "component",
                    Map.of(
                        "type", type,
                        "name", name,
                        "position", Map.of("x", 0, "y", 0),
                        "config",
                            Map.of(
                                "schedulingPeriod", schedulingPeriod,
                                "properties", properties,
                                "autoTerminatedRelationships", autoTerminate))));
    return new Processor(created.get("id").asText(), name, type);
  }

  void connect(String groupId, Processor source, Processor destination, String relationship) {
    call(
        "POST",
        "/nifi-api/process-groups/" + groupId + "/connections",
        Map.of(
            "revision", Map.of("version", 0),
            "component",
                Map.of(
                    "source", Map.of("id", source.id(), "groupId", groupId, "type", "PROCESSOR"),
                    "destination",
                        Map.of("id", destination.id(), "groupId", groupId, "type", "PROCESSOR"),
                    "selectedRelationships", List.of(relationship))));
  }

  void setGroupState(String groupId, String state) {
    call("PUT", "/nifi-api/flow/process-groups/" + groupId, Map.of("id", groupId, "state", state));
  }

  private JsonNode call(String method, String path, Object body) {
    HttpResponse<String> response = send(method, path, body);
    if (response.statusCode() / 100 != 2) {
      throw new IllegalStateException(
          method + " " + path + " -> " + response.statusCode() + ": " + response.body());
    }
    try {
      return JSON.readTree(response.body());
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private HttpResponse<String> send(String method, String path, Object body) {
    try {
      HttpRequest.Builder request =
          HttpRequest.newBuilder(base.resolve(path)).header("Accept", "application/json");
      if (body == null) {
        request.method(method, HttpRequest.BodyPublishers.noBody());
      } else {
        request
            .header("Content-Type", "application/json")
            .method(method, HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
      }
      return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
