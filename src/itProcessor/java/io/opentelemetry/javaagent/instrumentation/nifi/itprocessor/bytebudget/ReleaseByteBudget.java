package io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.bytebudget;

import java.util.List;
import java.util.Set;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.InputRequirement.Requirement;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.AllowableValue;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;

/**
 * Gives budget back. It has one outcome: the FlowFile always goes on to {@code success}, also when
 * its attributes are missing (that is logged). Only a Redis error holds it back (roll back and
 * yield): the ledger is a hard dependency.
 *
 * <ul>
 *   <li>{@code file}: a file that failed before the handoff (for example FetchS3Object failed)
 *   <li>{@code record}: one record's share, {@code ceil(budget.record.total / fragment.count)}
 *   <li>{@code batch}: what is left of the file's batch (split failure, zero records)
 * </ul>
 */
@InputRequirement(Requirement.INPUT_REQUIRED)
@Tags({"budget", "release", "test"})
@CapabilityDescription("Releases byte budget: a file, one record's share of a file, or a whole batch.")
public class ReleaseByteBudget extends AbstractProcessor {
  static final AllowableValue FILE = new AllowableValue("file", "File", "The file charge of a file that failed before the handoff");
  static final AllowableValue RECORD = new AllowableValue("record", "Record", "One record's share of the file's batch");
  static final AllowableValue BATCH = new AllowableValue("batch", "Batch", "What is left of the file's batch");

  static final PropertyDescriptor MODE =
      new PropertyDescriptor.Builder()
          .name("Mode")
          .required(true)
          .allowableValues(FILE, RECORD, BATCH)
          .defaultValue(RECORD.getValue())
          .build();

  static final Relationship SUCCESS =
      new Relationship.Builder().name("success").description("Always, once the release was tried").build();

  @Override
  protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
    return List.of(AcquireByteBudget.SERVICE, MODE);
  }

  @Override
  public Set<Relationship> getRelationships() {
    return Set.of(SUCCESS);
  }

  @Override
  public void onTrigger(ProcessContext context, ProcessSession session) throws ProcessException {
    FlowFile flowFile = session.get();
    if (flowFile == null) {
      return;
    }
    ByteBudgetService service =
        context.getProperty(AcquireByteBudget.SERVICE).asControllerService(ByteBudgetService.class);
    String mode = context.getProperty(MODE).getValue();
    try {
      switch (mode) {
        case "file" -> releaseFile(service, flowFile);
        case "record" -> releaseRecord(service, flowFile);
        default -> dropBatch(service, flowFile);
      }
    } catch (ByteBudgetException e) {
      getLogger().error("Byte budget unavailable, {} waits: {}", flowFile, e.getMessage());
      session.rollback();
      context.yield();
      return;
    }
    session.transfer(flowFile, SUCCESS);
  }

  private void releaseFile(ByteBudgetService service, FlowFile flowFile) {
    String fileId = flowFile.getAttribute(BudgetAttributes.FILE_ID);
    Long bytes = number(flowFile.getAttribute(BudgetAttributes.FILE_BYTES));
    if (fileId == null || bytes == null) {
      getLogger().warn("{} has no file budget attributes, nothing to release", flowFile);
      return;
    }
    service.releaseFile(fileId, bytes);
  }

  private void releaseRecord(ByteBudgetService service, FlowFile flowFile) {
    String batchId = flowFile.getAttribute(BudgetAttributes.RECORD_ID);
    Long total = number(flowFile.getAttribute(BudgetAttributes.RECORD_TOTAL));
    Long count = number(flowFile.getAttribute("fragment.count"));
    if (batchId == null || total == null || count == null || count < 1) {
      getLogger().warn("{} has no record budget attributes or fragment.count, nothing to release", flowFile);
      return;
    }
    service.releaseRecord(batchId, (total + count - 1) / count);
  }

  private void dropBatch(ByteBudgetService service, FlowFile flowFile) {
    String batchId = flowFile.getAttribute(BudgetAttributes.RECORD_ID);
    if (batchId == null) {
      getLogger().warn("{} has no {} attribute, nothing to release", flowFile, BudgetAttributes.RECORD_ID);
      return;
    }
    service.dropBatch(batchId);
  }

  private static Long number(String value) {
    try {
      return value == null ? null : Long.valueOf(value.trim());
    } catch (NumberFormatException e) {
      return null;
    }
  }
}
