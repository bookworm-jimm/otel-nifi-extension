package io.opentelemetry.javaagent.instrumentation.nifi.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Minimal NiFi REST API client: builds and runs small flows. */
final class NiFiClient {
  record Processor(String id, String name, String type) {}

  static final class HttpStatusException extends IllegalStateException {
    final int status;

    HttpStatusException(String request, int status, String body) {
      super(request + " -> " + status + ": " + body);
      this.status = status;
    }
  }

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

  /**
   * Creates a controller service in the group, enables it and waits until it is enabled. Returns its
   * id, to be used as the value of a processor property that references the service.
   */
  String createControllerService(
      String groupId, String type, String name, Map<String, String> properties) {
    String id =
        call(
                "POST",
                "/nifi-api/process-groups/" + groupId + "/controller-services",
                Map.of(
                    "revision", Map.of("version", 0),
                    "component",
                        Map.of(
                            "type", type,
                            "name", name,
                            "position", Map.of("x", 0, "y", 0),
                            "properties", properties)))
            .get("id")
            .asText();
    int version =
        call("GET", "/nifi-api/controller-services/" + id, null)
            .path("revision")
            .path("version")
            .asInt();
    call(
        "PUT",
        "/nifi-api/controller-services/" + id + "/run-status",
        Map.of("revision", Map.of("version", version), "state", "ENABLED"));
    awaitControllerServiceState(id, "ENABLED");
    return id;
  }

  private void awaitControllerServiceState(String id, String state) {
    JsonNode component = null;
    for (int i = 0; i < 100; i++) {
      component = call("GET", "/nifi-api/controller-services/" + id, null).path("component");
      if (component.path("state").asText().equals(state)) {
        return;
      }
      sleep(200);
    }
    throw new IllegalStateException(
        "Controller service '"
            + component.path("name").asText()
            + "' is not "
            + state
            + ": state "
            + component.path("state").asText()
            + ", validation errors "
            + component.path("validationErrors"));
  }

  /** Disables the controller services of the group (its processors must be stopped). */
  private void disableControllerServices(String groupId) {
    List<String> ids = new ArrayList<>();
    for (JsonNode service :
        call(
                "GET",
                "/nifi-api/flow/process-groups/" + groupId + "/controller-services?includeAncestorGroups=false",
                null)
            .path("controllerServices")) {
      ids.add(service.get("id").asText());
    }
    if (ids.isEmpty()) {
      return;
    }
    for (int attempt = 0; ; attempt++) {
      try {
        call(
            "PUT",
            "/nifi-api/flow/process-groups/" + groupId + "/controller-services",
            Map.of("id", groupId, "state", "DISABLED"));
        break;
      } catch (HttpStatusException e) {
        // 409: a processor that uses the service is still stopping
        if (e.status != 409 || attempt >= 40) {
          throw e;
        }
        sleep(250);
      }
    }
    ids.forEach(id -> awaitControllerServiceState(id, "DISABLED"));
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

  /**
   * A connection with several relationships and extra settings of the connection component, for example
   * {@code prioritizers} or {@code backPressureObjectThreshold}.
   */
  void connect(
      String groupId,
      Processor source,
      Processor destination,
      List<String> relationships,
      Map<String, Object> settings) {
    Map<String, Object> component = new java.util.LinkedHashMap<>(settings);
    component.put("source", Map.of("id", source.id(), "groupId", groupId, "type", "PROCESSOR"));
    component.put("destination", Map.of("id", destination.id(), "groupId", groupId, "type", "PROCESSOR"));
    component.put("selectedRelationships", relationships);
    call(
        "POST",
        "/nifi-api/process-groups/" + groupId + "/connections",
        Map.of("revision", Map.of("version", 0), "component", component));
  }

  /** Creates a parameter context with the given parameters (name -> value, not sensitive). Returns its id. */
  String createParameterContext(String name, Map<String, String> parameters) {
    return call(
            "POST",
            "/nifi-api/parameter-contexts",
            Map.of(
                "revision", Map.of("version", 0),
                "component", Map.of("name", name, "parameters", parameterEntities(parameters))))
        .get("id")
        .asText();
  }

  private static List<Map<String, Object>> parameterEntities(Map<String, String> parameters) {
    List<Map<String, Object>> entities = new ArrayList<>();
    parameters.forEach(
        (key, value) ->
            entities.add(
                Map.of("parameter", Map.of("name", key, "value", value, "sensitive", false))));
    return entities;
  }

  /** Makes the process group use the parameter context. */
  void setGroupParameterContext(String groupId, String parameterContextId) {
    int version =
        call("GET", "/nifi-api/process-groups/" + groupId, null).path("revision").path("version").asInt();
    call(
        "PUT",
        "/nifi-api/process-groups/" + groupId,
        Map.of(
            "revision", Map.of("version", version),
            "component", Map.of("id", groupId, "parameterContext", Map.of("id", parameterContextId))));
  }

  /**
   * Changes parameter values and waits until NiFi has applied them. NiFi stops and restarts the
   * components that use a parameter that changes.
   */
  void updateParameters(String parameterContextId, Map<String, String> parameters) {
    int version =
        call("GET", "/nifi-api/parameter-contexts/" + parameterContextId, null)
            .path("revision")
            .path("version")
            .asInt();
    String path = "/nifi-api/parameter-contexts/" + parameterContextId + "/update-requests";
    String requestId =
        call(
                "POST",
                path,
                Map.of(
                    "revision", Map.of("version", version),
                    "component",
                        Map.of(
                            "id", parameterContextId,
                            "parameters", parameterEntities(parameters))))
            .path("request")
            .get("requestId")
            .asText();
    for (int i = 0; i < 600; i++) {
      JsonNode request = call("GET", path + "/" + requestId, null).path("request");
      if (request.path("complete").asBoolean()) {
        call("DELETE", path + "/" + requestId, null);
        if (!request.path("failureReason").isMissingNode() && !request.path("failureReason").isNull()) {
          throw new IllegalStateException("Parameter update failed: " + request.path("failureReason").asText());
        }
        return;
      }
      sleep(250);
    }
    throw new IllegalStateException("Parameter update of " + parameterContextId + " did not finish");
  }

  /** Removes the parameter context with this name, if there is one (no group may use it any more). */
  void deleteParameterContext(String name) {
    for (JsonNode context :
        call("GET", "/nifi-api/flow/parameter-contexts", null).path("parameterContexts")) {
      if (context.path("component").path("name").asText().equals(name)) {
        String id = context.get("id").asText();
        int version =
            call("GET", "/nifi-api/parameter-contexts/" + id, null).path("revision").path("version").asInt();
        call("DELETE", "/nifi-api/parameter-contexts/" + id + "?version=" + version, null);
      }
    }
  }

  /** The id of the parameter context with this name. */
  String parameterContextId(String name) {
    for (JsonNode context :
        call("GET", "/nifi-api/flow/parameter-contexts", null).path("parameterContexts")) {
      if (context.path("component").path("name").asText().equals(name)) {
        return context.get("id").asText();
      }
    }
    throw new IllegalStateException("No parameter context named " + name);
  }

  /** FlowFiles the processor took in during the last five minutes (NiFi's status window). */
  long flowFilesIn(String groupId, String processorName) {
    return processorSnapshot(groupId, processorName).path("flowFilesIn").asLong();
  }

  /** FlowFiles the processor sent out during the last five minutes (NiFi's status window). */
  long flowFilesOut(String groupId, String processorName) {
    return processorSnapshot(groupId, processorName).path("flowFilesOut").asLong();
  }

  private JsonNode processorSnapshot(String groupId, String processorName) {
    for (JsonNode status :
        call("GET", "/nifi-api/flow/process-groups/" + groupId + "/status", null)
            .path("processGroupStatus")
            .path("aggregateSnapshot")
            .path("processorStatusSnapshots")) {
      if (status.path("processorStatusSnapshot").path("name").asText().equals(processorName)) {
        return status.path("processorStatusSnapshot");
      }
    }
    throw new IllegalStateException("No processor named " + processorName + " in group " + groupId);
  }

  /** FlowFiles waiting in the queues of the process group and its children. */
  long queuedFlowFiles(String groupId) {
    return call("GET", "/nifi-api/flow/process-groups/" + groupId + "/status", null)
        .path("processGroupStatus")
        .path("aggregateSnapshot")
        .path("flowFilesQueued")
        .asLong();
  }

  Optional<String> findChildGroup(String parentId, String name) {
    for (JsonNode group :
        call("GET", "/nifi-api/process-groups/" + parentId + "/process-groups", null)
            .path("processGroups")) {
      if (group.path("component").path("name").asText().equals(name)) {
        return Optional.of(group.get("id").asText());
      }
    }
    return Optional.empty();
  }

  List<Processor> processors(String groupId) {
    List<Processor> result = new ArrayList<>();
    for (JsonNode processor :
        call("GET", "/nifi-api/process-groups/" + groupId + "/processors", null)
            .path("processors")) {
      JsonNode component = processor.get("component");
      result.add(
          new Processor(
              processor.get("id").asText(),
              component.get("name").asText(),
              component.get("type").asText()));
    }
    return result;
  }

  List<String> validationErrors(String groupId) {
    List<String> errors = new ArrayList<>();
    for (JsonNode processor :
        call("GET", "/nifi-api/process-groups/" + groupId + "/processors", null)
            .path("processors")) {
      for (JsonNode error : processor.path("component").path("validationErrors")) {
        errors.add(processor.path("component").path("name").asText() + ": " + error.asText());
      }
    }
    return errors;
  }

  /**
   * The system diagnostics of NiFi: heap, garbage collection, threads and repositories. {@code nodewise} adds one
   * snapshot per node in a cluster.
   */
  JsonNode systemDiagnostics() {
    return call("GET", "/nifi-api/system-diagnostics?nodewise=true", null).path("systemDiagnostics");
  }

  /** Moves the processor on the canvas (x to the right, y down, in pixels). */
  void setProcessorPosition(String processorId, double x, double y) {
    int version =
        call("GET", "/nifi-api/processors/" + processorId, null).path("revision").path("version").asInt();
    call(
        "PUT",
        "/nifi-api/processors/" + processorId,
        Map.of(
            "revision", Map.of("version", version),
            "component", Map.of("id", processorId, "position", Map.of("x", x, "y", y))));
  }

  /** State is RUNNING, STOPPED or RUN_ONCE. RUN_ONCE fails with 409 while the processor is busy. */
  void setProcessorState(String processorId, String state) {
    int version =
        call("GET", "/nifi-api/processors/" + processorId, null).path("revision").path("version").asInt();
    call(
        "PUT",
        "/nifi-api/processors/" + processorId + "/run-status",
        Map.of("revision", Map.of("version", version), "state", state));
  }

  /** Empties the queues of the group, stops it, disables its controller services and deletes it. */
  void deleteGroup(String groupId) {
    setGroupState(groupId, "STOPPED");
    disableControllerServices(groupId);
    for (JsonNode connection :
        call("GET", "/nifi-api/process-groups/" + groupId + "/connections", null)
            .path("connections")) {
      String drop = "/nifi-api/flowfile-queues/" + connection.get("id").asText() + "/drop-requests";
      String requestId = call("POST", drop, null).path("dropRequest").get("id").asText();
      for (int i = 0; i < 50; i++) {
        if (call("GET", drop + "/" + requestId, null).path("dropRequest").path("finished").asBoolean()) {
          break;
        }
        sleep(200);
      }
      call("DELETE", drop + "/" + requestId, null);
    }
    int version =
        call("GET", "/nifi-api/process-groups/" + groupId, null).path("revision").path("version").asInt();
    call("DELETE", "/nifi-api/process-groups/" + groupId + "?version=" + version, null);
  }

  static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  void setGroupState(String groupId, String state) {
    call("PUT", "/nifi-api/flow/process-groups/" + groupId, Map.of("id", groupId, "state", state));
  }

  private JsonNode call(String method, String path, Object body) {
    HttpResponse<String> response = send(method, path, body);
    if (response.statusCode() / 100 != 2) {
      throw new HttpStatusException(method + " " + path, response.statusCode(), response.body());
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
