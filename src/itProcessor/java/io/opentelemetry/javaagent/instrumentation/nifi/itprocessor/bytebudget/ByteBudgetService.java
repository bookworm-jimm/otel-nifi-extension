package io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.bytebudget;

import org.apache.nifi.controller.ControllerService;

/**
 * The byte budgets of the flow (see docs/byte-budget-flow-control.md): a {@code file} budget for
 * files that are admitted but not yet split, and a {@code record} budget for files whose records
 * are being processed. Every method throws {@link ByteBudgetException} when the ledger (Redis) cannot
 * be reached; the processors then roll back and yield.
 */
public interface ByteBudgetService extends ControllerService {

  /**
   * Admits a file if the file budget has room (remaining = limit - inflight is positive) and charges
   * {@code bytes} to it. Asking again for a file that is already admitted is granted without a second
   * charge.
   */
  boolean acquireFile(String leaseId, long bytes);

  /**
   * The atomic swap just before the split: if the record budget has room, releases the file charge
   * and charges the records of the file ({@code ceil(fileBytes x multiplier)}) as one batch.
   *
   * @return the bytes charged to the record budget, or -1 when the record budget has no room (nothing
   *     changed)
   */
  long handoff(String fileId, long fileBytes);

  /** Releases the file charge (a failure before the handoff). */
  void releaseFile(String leaseId, long bytes);

  /** Gives back one record's share of the file's batch. Returns the bytes credited. */
  long releaseRecord(String fileId, long shareBytes);

  /** Gives back what is left of the file's batch (split failure, zero records). Returns the bytes credited. */
  long dropBatch(String fileId);
}
