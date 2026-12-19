package io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.bytebudget;

/** FlowFile attributes that carry a charge from the gate to its release. */
final class BudgetAttributes {
  /** Lease id of the file in the file budget (also the id of its batch in the record budget). */
  static final String FILE_ID = "budget.file.id";

  static final String FILE_BYTES = "budget.file.bytes";

  /** Id of the file's batch in the record budget. Inherited by the split children. */
  static final String RECORD_ID = "budget.record.id";

  /** Bytes charged to the record budget for the whole file. Inherited by the split children. */
  static final String RECORD_TOTAL = "budget.record.total";

  private BudgetAttributes() {}
}
