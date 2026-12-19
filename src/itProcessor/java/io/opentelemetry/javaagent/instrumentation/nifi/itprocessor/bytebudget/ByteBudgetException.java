package io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.bytebudget;

/** The ledger (Redis) could not be used. */
public class ByteBudgetException extends RuntimeException {
  public ByteBudgetException(String message, Throwable cause) {
    super(message, cause);
  }
}
