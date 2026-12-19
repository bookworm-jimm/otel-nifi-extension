package io.opentelemetry.javaagent.instrumentation.nifi.itprocessor.bytebudget;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.InputRequirement.Requirement;
import org.apache.nifi.annotation.behavior.TriggerSerially;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;

/**
 * The boundary between the file budget and the record budget, placed just before the split. In one
 * Redis step it checks the record budget and, only if it has room, releases the file charge and
 * charges the records of the file. When the record budget is full the FlowFile is rolled back (it
 * stays charged to the file budget and at the head of the queue) and the processor yields.
 */
@TriggerSerially
@InputRequirement(Requirement.INPUT_REQUIRED)
@Tags({"budget", "gate", "test"})
@CapabilityDescription(
    "Atomically swaps the file charge for the record charge of the file when the record budget has room.")
@WritesAttributes({
  @WritesAttribute(attribute = "budget.record.id", description = "Id of the file's batch in the record budget"),
  @WritesAttribute(attribute = "budget.record.total", description = "Bytes charged to the record budget")
})
public class HandoffByteBudget extends AbstractProcessor {
  static final Relationship SUCCESS =
      new Relationship.Builder().name("success").description("The records were charged").build();
  static final Relationship FAILURE =
      new Relationship.Builder()
          .name("failure")
          .description("The budget attributes of the FlowFile are missing or not numbers")
          .build();

  @Override
  protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
    return List.of(AcquireByteBudget.SERVICE);
  }

  @Override
  public Set<Relationship> getRelationships() {
    return Set.of(SUCCESS, FAILURE);
  }

  @Override
  public void onTrigger(ProcessContext context, ProcessSession session) throws ProcessException {
    FlowFile flowFile = session.get();
    if (flowFile == null) {
      return;
    }
    String fileId = flowFile.getAttribute(BudgetAttributes.FILE_ID);
    long fileBytes;
    try {
      fileBytes = Long.parseLong(flowFile.getAttribute(BudgetAttributes.FILE_BYTES));
    } catch (RuntimeException e) {
      fileBytes = -1;
    }
    if (fileId == null || fileBytes < 0) {
      getLogger().error("{} has no {} / {} attributes", flowFile, BudgetAttributes.FILE_ID, BudgetAttributes.FILE_BYTES);
      session.transfer(flowFile, FAILURE);
      return;
    }
    ByteBudgetService service =
        context.getProperty(AcquireByteBudget.SERVICE).asControllerService(ByteBudgetService.class);
    long total;
    try {
      total = service.handoff(fileId, fileBytes);
    } catch (ByteBudgetException e) {
      getLogger().error("Byte budget unavailable, {} waits: {}", flowFile, e.getMessage());
      session.rollback();
      context.yield();
      return;
    }
    if (total < 0) {
      getLogger().debug("Record budget full, {} waits", flowFile);
      session.rollback();
      context.yield();
      return;
    }
    Map<String, String> attributes = new HashMap<>();
    attributes.put(BudgetAttributes.RECORD_ID, fileId);
    attributes.put(BudgetAttributes.RECORD_TOTAL, Long.toString(total));
    flowFile = session.putAllAttributes(flowFile, attributes);
    session.transfer(flowFile, SUCCESS);
  }
}
