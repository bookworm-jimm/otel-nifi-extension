package io.opentelemetry.javaagent.instrumentation.nifi.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * The byte-budget flow of docs/byte-budget-flow-control.md on the docker/compose.yml stack (NiFi with
 * the test NAR, Redis, S3 object store): the Lua scripts of the budgets against Redis, then the flow
 * itself with test data, other settings and a Redis outage. The checks are in {@link
 * ByteBudgetScriptChecks} and {@link ByteBudgetChecks}, which {@code scripts/nifi-flows verify} runs
 * against a stack that is already up. The last test checks that the processors' heap allocation metrics of
 * the extension reached Prometheus, which needs the flow to have run first.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ByteBudgetIT {
  private OtelNifiStack stack;
  private NiFiClient nifi;

  @BeforeAll
  void startStack() {
    stack = new OtelNifiStack();
    stack.start();
    nifi = new NiFiClient(stack.nifiUri());
    await("NiFi ready").atMost(Duration.ofMinutes(6)).pollInterval(Duration.ofSeconds(5)).until(nifi::isUp);
  }

  @AfterAll
  void stopStack() throws Exception {
    if (stack != null) {
      stack.dumpLogs();
      stack.close();
    }
  }

  @TestFactory
  @Order(1)
  Stream<DynamicTest> scripts() {
    ByteBudgetScriptChecks checks = new ByteBudgetScriptChecks("localhost", stack.redisPort());
    return tests(checks.checks()).onClose(checks::close);
  }

  @TestFactory
  @Order(2)
  Stream<DynamicTest> flow() {
    ByteBudgetChecks checks =
        new ByteBudgetChecks(
            nifi,
            stack.objectStore(),
            "localhost",
            stack.redisPort(),
            stack.redisControl(),
            stack.outputFiles());
    return tests(checks.scenarios());
  }

  /** The agent exports every 5 s through Alloy; the flow of {@link #flow()} has run all of these processors. */
  @Test
  @Order(3)
  void processorAllocationMetricsReachPrometheus() {
    PrometheusClient prometheus = new PrometheusClient(stack.prometheusUri());
    for (String processor : List.of("SplitAvro", "ConvertToJson", "Multiply")) {
      // the checks add a suffix to the names of what they create (SplitAvro-bound-13a6)
      String selector = "{nifi_processor_name=~\"" + processor + "(-.*)?\"}";
      await(processor + " allocation")
          .atMost(Duration.ofSeconds(90))
          .pollInterval(Duration.ofSeconds(3))
          .untilAsserted(
              () -> {
                assertThat(prometheus.value("sum(nifi_processor_allocated_bytes_total" + selector + ")").orElse(0))
                    .as("bytes allocated")
                    .isGreaterThan(0);
                assertThat(prometheus.value("count(nifi_processor_working_set_bytes" + selector + ")").orElse(0))
                    .as("working set series")
                    .isGreaterThan(0);
                assertThat(
                        prometheus
                            .value("sum(nifi_processor_trigger_allocated_bytes_count" + selector + ")")
                            .orElse(0))
                    .as("triggers in the histogram")
                    .isGreaterThan(0);
              });
    }
  }

  private static Stream<DynamicTest> tests(Map<String, Runnable> checks) {
    return checks.entrySet().stream()
        .map(check -> dynamicTest(check.getKey(), () -> check.getValue().run()));
  }
}
