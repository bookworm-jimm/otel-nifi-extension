package io.opentelemetry.javaagent.instrumentation.nifi.it;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

import java.time.Duration;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.TestInstance;

/**
 * The byte-budget flow of docs/byte-budget-flow-control.md on the docker/compose.yml stack (NiFi with
 * the test NAR, Redis, S3 object store): the Lua scripts of the budgets against Redis, then the flow
 * itself with test data, other settings and a Redis outage. The checks are in {@link
 * ByteBudgetScriptChecks} and {@link ByteBudgetChecks}, which {@code scripts/nifi-flows verify} runs
 * against a stack that is already up.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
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
  Stream<DynamicTest> scripts() {
    ByteBudgetScriptChecks checks = new ByteBudgetScriptChecks("localhost", stack.redisPort());
    return tests(checks.checks()).onClose(checks::close);
  }

  @TestFactory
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

  private static Stream<DynamicTest> tests(Map<String, Runnable> checks) {
    return checks.entrySet().stream()
        .map(check -> dynamicTest(check.getKey(), () -> check.getValue().run()));
  }
}
