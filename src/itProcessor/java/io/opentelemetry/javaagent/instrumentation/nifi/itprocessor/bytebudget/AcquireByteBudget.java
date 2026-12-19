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
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

/**
 * The file gate. Admits a file only while the file budget has room. When it has not, the FlowFile
 * is rolled back so it stays at the head of the queue (give the connection a first in, first out
 * prioritizer) and the processor yields.
 *
 * <p>In a cluster set Execution Node to Primary on this processor, before any load balanced
 * connection: one queue and one head give a global first in, first out order. (NiFi does not allow the
 * {@code PrimaryNodeOnly} annotation on a processor with an incoming connection.)
 */
@TriggerSerially
@InputRequirement(Requirement.INPUT_REQUIRED)
@Tags({"budget", "gate", "test"})
@CapabilityDescription("Admits a file when the file byte budget has room, charging its size to the budget.")
@WritesAttributes({
  @WritesAttribute(attribute = "budget.file.id", description = "Lease id of the file in the file budget"),
  @WritesAttribute(attribute = "budget.file.bytes", description = "Bytes charged to the file budget")
})
public class AcquireByteBudget extends AbstractProcessor {
  static final PropertyDescriptor SERVICE =
      new PropertyDescriptor.Builder()
          .name("Byte Budget Service")
          .identifiesControllerService(ByteBudgetService.class)
          .required(true)
          .build();

  static final PropertyDescriptor LEASE_ID =
      new PropertyDescriptor.Builder()
          .name("Lease Id")
          .description("Identifies the file in the budget. Must be unique per file in flight.")
          .required(true)
          .defaultValue("${s3.bucket}/${filename}/${s3.etag}")
          .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
          .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
          .build();

  static final PropertyDescriptor BYTES =
      new PropertyDescriptor.Builder()
          .name("Bytes")
          .description("Size of the original file in bytes.")
          .required(true)
          .defaultValue("${s3.length}")
          .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
          .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
          .build();

  static final Relationship SUCCESS =
      new Relationship.Builder().name("success").description("The file was admitted").build();
  static final Relationship FAILURE =
      new Relationship.Builder()
          .name("failure")
          .description("The lease id or the size could not be read from the FlowFile")
          .build();

  @Override
  protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
    return List.of(SERVICE, LEASE_ID, BYTES);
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
    String leaseId = context.getProperty(LEASE_ID).evaluateAttributeExpressions(flowFile).getValue();
    long bytes;
    try {
      bytes = Long.parseLong(context.getProperty(BYTES).evaluateAttributeExpressions(flowFile).getValue().trim());
    } catch (RuntimeException e) {
      getLogger().error("Cannot read the file size of {}", flowFile, e);
      session.transfer(flowFile, FAILURE);
      return;
    }
    ByteBudgetService service = context.getProperty(SERVICE).asControllerService(ByteBudgetService.class);
    boolean granted;
    try {
      granted = service.acquireFile(leaseId, bytes);
    } catch (ByteBudgetException e) {
      getLogger().error("Byte budget unavailable, {} waits: {}", flowFile, e.getMessage());
      session.rollback();
      context.yield();
      return;
    }
    if (!granted) {
      getLogger().debug("File budget full, {} ({} B) waits", flowFile, bytes);
      session.rollback();
      context.yield();
      return;
    }
    Map<String, String> attributes = new HashMap<>();
    attributes.put(BudgetAttributes.FILE_ID, leaseId);
    attributes.put(BudgetAttributes.FILE_BYTES, Long.toString(bytes));
    flowFile = session.putAllAttributes(flowFile, attributes);
    session.transfer(flowFile, SUCCESS);
  }
}
