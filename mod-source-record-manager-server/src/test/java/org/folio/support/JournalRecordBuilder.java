package org.folio.support;

import io.vertx.core.Future;
import java.util.Date;
import org.folio.dao.JournalRecordDao;
import org.folio.rest.jaxrs.model.JournalRecord;

/**
 * Builds {@link JournalRecord} fixtures. Only the values a test cares about have to be set:
 *
 * <pre>{@code
 * journalRecord(jobExecutionId, sourceId).created(ITEM).entity(itemId, "it001").holdingsId(holdingsId).build()
 * }</pre>
 */
public final class JournalRecordBuilder {

  private final JournalRecord journalRecord;

  private JournalRecordBuilder(String jobExecutionId, String sourceId) {
    journalRecord = new JournalRecord()
      .withJobExecutionId(jobExecutionId)
      .withSourceId(sourceId)
      .withSourceRecordOrder(0)
      .withActionStatus(JournalRecord.ActionStatus.COMPLETED);
  }

  public static JournalRecordBuilder journalRecord(String jobExecutionId, String sourceId) {
    return new JournalRecordBuilder(jobExecutionId, sourceId);
  }

  /**
   * Saves the records one after another, so that they are stored in the given order.
   */
  public static Future<Void> saveInOrder(JournalRecordDao dao, String tenantId, JournalRecord... records) {
    Future<Void> result = Future.succeededFuture();
    for (var record : records) {
      result = result.compose(v -> dao.save(record, tenantId).mapEmpty());
    }
    return result;
  }

  public JournalRecordBuilder action(JournalRecord.ActionType actionType, JournalRecord.EntityType entityType) {
    journalRecord.withActionType(actionType).withEntityType(entityType);
    return this;
  }

  public JournalRecordBuilder created(JournalRecord.EntityType entityType) {
    return action(JournalRecord.ActionType.CREATE, entityType);
  }

  public JournalRecordBuilder updated(JournalRecord.EntityType entityType) {
    return action(JournalRecord.ActionType.UPDATE, entityType);
  }

  /**
   * The status is {@code COMPLETED} unless this or {@link #failed(String)} is called.
   */
  public JournalRecordBuilder status(JournalRecord.ActionStatus actionStatus) {
    journalRecord.withActionStatus(actionStatus);
    return this;
  }

  public JournalRecordBuilder failed(String errorMessage) {
    journalRecord.withActionStatus(JournalRecord.ActionStatus.ERROR).withError(errorMessage);
    return this;
  }

  public JournalRecordBuilder error(String errorMessage) {
    journalRecord.withError(errorMessage);
    return this;
  }

  public JournalRecordBuilder entity(String entityId, String entityHrid) {
    journalRecord.withEntityId(entityId).withEntityHrId(entityHrid);
    return this;
  }

  public JournalRecordBuilder title(String title) {
    journalRecord.withTitle(title);
    return this;
  }

  public JournalRecordBuilder order(int sourceRecordOrder) {
    journalRecord.withSourceRecordOrder(sourceRecordOrder);
    return this;
  }

  public JournalRecordBuilder instanceId(String instanceId) {
    journalRecord.withInstanceId(instanceId);
    return this;
  }

  public JournalRecordBuilder holdingsId(String holdingsId) {
    journalRecord.withHoldingsId(holdingsId);
    return this;
  }

  public JournalRecordBuilder permanentLocationId(String permanentLocationId) {
    journalRecord.withPermanentLocationId(permanentLocationId);
    return this;
  }

  public JournalRecordBuilder orderId(String orderId) {
    journalRecord.withOrderId(orderId);
    return this;
  }

  public JournalRecordBuilder tenantId(String tenantId) {
    journalRecord.withTenantId(tenantId);
    return this;
  }

  public JournalRecord build() {
    return journalRecord.withActionDate(new Date());
  }
}
