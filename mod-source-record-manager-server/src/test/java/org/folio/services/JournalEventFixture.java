package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.from;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.assertj.core.api.ObjectAssert;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;

/**
 * Event payloads and journal record assertions shared by the {@code JournalUtil} tests.
 */
final class JournalEventFixture {

  static final String CURRENT_EVENT_TYPE = "CURRENT_EVENT_TYPE";

  private JournalEventFixture() {
  }

  static String uuid() {
    return UUID.randomUUID().toString();
  }

  static JsonObject recordJson(String snapshotId) {
    return new JsonObject()
      .put("id", uuid())
      .put("snapshotId", snapshotId)
      .put("order", 1);
  }

  static JsonObject entityJson(String id, String hrid) {
    return new JsonObject()
      .put("id", id)
      .put("hrid", hrid);
  }

  static JsonObject holdingsJson(String id, String hrid, String instanceId) {
    return entityJson(id, hrid).put("instanceId", instanceId);
  }

  static String jsonArray(JsonObject... elements) {
    return new JsonArray(List.of(elements)).encode();
  }

  static HashMap<String, String> recordContext(JournalRecord.EntityType recordType, String snapshotId,
                                               String incomingRecordId) {
    return new HashMap<>(Map.of(
      recordType.value(), recordJson(snapshotId).encode(),
      DataImportContextKeys.INCOMING_RECORD_ID, incomingRecordId));
  }

  static DataImportEventPayload payload(String eventType, HashMap<String, String> context) {
    return new DataImportEventPayload()
      .withEventType(eventType)
      .withContext(context);
  }

  /**
   * Asserts the source, entity and action fields of a record built from the first incoming record of a file.
   */
  static ObjectAssert<JournalRecord> assertRecordFields(JournalRecord actual, String snapshotId,
                                                        String incomingRecordId,
                                                        JournalRecord.EntityType entityType,
                                                        JournalRecord.ActionType actionType,
                                                        JournalRecord.ActionStatus actionStatus) {
    return assertThat(actual)
      .returns(snapshotId, from(JournalRecord::getJobExecutionId))
      .returns(incomingRecordId, from(JournalRecord::getSourceId))
      .returns(1, from(JournalRecord::getSourceRecordOrder))
      .returns(entityType, from(JournalRecord::getEntityType))
      .returns(actionType, from(JournalRecord::getActionType))
      .returns(actionStatus, from(JournalRecord::getActionStatus));
  }

  /**
   * Same as {@link #assertRecordFields} and additionally requires the action date to be set.
   */
  static ObjectAssert<JournalRecord> assertDatedRecord(JournalRecord actual, String snapshotId,
                                                       String incomingRecordId,
                                                       JournalRecord.EntityType entityType,
                                                       JournalRecord.ActionType actionType,
                                                       JournalRecord.ActionStatus actionStatus) {
    return assertRecordFields(actual, snapshotId, incomingRecordId, entityType, actionType, actionStatus)
      .doesNotReturn(null, from(JournalRecord::getActionDate));
  }
}
