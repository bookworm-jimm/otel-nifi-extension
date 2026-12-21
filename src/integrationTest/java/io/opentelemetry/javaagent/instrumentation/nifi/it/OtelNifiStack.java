package io.opentelemetry.javaagent.instrumentation.nifi.it;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.testcontainers.containers.ComposeContainer;
import org.testcontainers.containers.output.OutputFrame;

/**
 * Starts docker/compose.yml (NiFi + agent + extension, S3 object store, Alloy, Tempo, Prometheus, Grafana) on free host ports
 * and keeps the container output so it can be inspected after a failure.
 */
final class OtelNifiStack implements AutoCloseable {
  private static final List<String> SERVICES = List.of("nifi", "minio", "kafka", "redis", "alloy", "tempo", "prometheus", "grafana");

  private final ComposeContainer compose;
  private ObjectStore objectStore;
  private KafkaBroker kafka;
  private final Map<String, List<String>> logs = new java.util.LinkedHashMap<>();
  private final int nifiPort = freePort();
  private final int listenHttpPort = freePort();
  private final int s3Port = freePort();
  private final int kafkaPort = freePort();
  private final int redisPort = freePort();
  private final int tempoPort = freePort();
  private final int prometheusPort = freePort();
  private final int grafanaPort = freePort();
  private final int alloyUiPort = freePort();

  OtelNifiStack() {
    File composeFile = new File(System.getProperty("nifi.it.composeFile"));
    compose =
        new ComposeContainer(composeFile)
            .withEnv(
                Map.of(
                    "NIFI_PORT", String.valueOf(nifiPort),
                    "LISTEN_HTTP_PORT", String.valueOf(listenHttpPort),
                    "S3_PORT", String.valueOf(s3Port),
                    "KAFKA_PORT", String.valueOf(kafkaPort),
                    "REDIS_PORT", String.valueOf(redisPort),
                    "TEMPO_PORT", String.valueOf(tempoPort),
                    "PROMETHEUS_PORT", String.valueOf(prometheusPort),
                    "GRAFANA_PORT", String.valueOf(grafanaPort),
                    "ALLOY_UI_PORT", String.valueOf(alloyUiPort)));
    for (String service : SERVICES) {
      List<String> lines = new CopyOnWriteArrayList<>();
      logs.put(service, lines);
      Consumer<OutputFrame> consumer = frame -> lines.add(frame.getUtf8StringWithoutLineEnding());
      compose.withLogConsumer(service, consumer);
    }
  }

  void start() {
    compose.start();
  }

  URI nifiUri() {
    return URI.create("http://localhost:" + nifiPort);
  }

  URI listenHttpUri() {
    return URI.create("http://localhost:" + listenHttpPort);
  }

  /** Client for the S3-compatible object store. */
  synchronized ObjectStore objectStore() {
    if (objectStore == null) {
      objectStore = new ObjectStore(URI.create("http://localhost:" + s3Port));
    }
    return objectStore;
  }

  /** Client for the Kafka broker. */
  synchronized KafkaBroker kafka() {
    if (kafka == null) {
      kafka = new KafkaBroker("localhost:" + kafkaPort);
    }
    return kafka;
  }

  /** Host port of the Redis of the stack. */
  int redisPort() {
    return redisPort;
  }

  /** Stops and starts the Redis container (the host port stays the same). */
  ByteBudgetChecks.RedisControl redisControl() {
    String id = compose.getContainerByServiceName("redis").orElseThrow().getContainerId();
    var docker = org.testcontainers.DockerClientFactory.instance().client();
    return new ByteBudgetChecks.RedisControl() {
      @Override
      public void stop() {
        docker.stopContainerCmd(id).exec();
      }

      @Override
      public void start() {
        docker.startContainerCmd(id).exec();
      }
    };
  }

  /** Reads and clears the files the byte-budget flow writes in the NiFi container. */
  ByteBudgetChecks.OutputFiles outputFiles() {
    var nifi = compose.getContainerByServiceName("nifi").orElseThrow();
    return new ByteBudgetChecks.OutputFiles() {
      @Override
      public void clear(String directory) {
        exec("rm -f " + directory + "/*");
      }

      @Override
      public Map<String, String> read(String directory) {
        return ByteBudgetChecks.parseFiles(
            exec("cd " + directory + " && " + ByteBudgetChecks.PRINT_FILES));
      }

      private String exec(String script) {
        try {
          var result = nifi.execInContainer("sh", "-c", script);
          if (result.getExitCode() != 0) {
            throw new IllegalStateException("'" + script + "' failed: " + result.getStderr());
          }
          return result.getStdout();
        } catch (IOException e) {
          throw new IllegalStateException(e);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    };
  }

  URI tempoUri() {
    return URI.create("http://localhost:" + tempoPort);
  }

  URI prometheusUri() {
    return URI.create("http://localhost:" + prometheusPort);
  }

  URI grafanaUri() {
    return URI.create("http://localhost:" + grafanaPort);
  }

  List<String> logLines(String service) {
    return logs.get(service);
  }

  /** Writes the output of every service to build/integration-logs/<service>.log. */
  void dumpLogs() throws IOException {
    Path dir = Path.of(System.getProperty("nifi.it.logDir"));
    Files.createDirectories(dir);
    for (var entry : logs.entrySet()) {
      Files.write(dir.resolve(entry.getKey() + ".log"), entry.getValue());
    }
  }

  @Override
  public synchronized void close() {
    if (objectStore != null) {
      objectStore.close();
    }
    if (kafka != null) {
      kafka.close();
    }
    compose.stop();
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
