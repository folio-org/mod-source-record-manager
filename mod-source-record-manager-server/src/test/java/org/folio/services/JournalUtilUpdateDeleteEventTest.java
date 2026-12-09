package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.from;
import static org.folio.DataImportEventTypes.DI_SRS_MARC_BIB_RECORD_UPDATED;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.COMPLETED;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.DELETE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.UPDATE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.services.JournalEventFixture.assertDatedRecord;
import static org.folio.services.JournalEventFixture.payload;
import static org.folio.services.JournalEventFixture.recordContext;
import static org.folio.services.JournalEventFixture.recordJson;
import static org.folio.services.JournalEventFixture.uuid;
import static org.folio.services.journal.JournalUtil.DELETED_MARC_AUTHORITY_KEY;

import io.vertx.core.json.Json;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.folio.Record;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class JournalUtilUpdateDeleteEventTest {

  @Test
  @DisplayName("should set the central tenant id from the payload when a MARC bib is updated")
  void shouldSetCentralTenantId_whenPayloadContainsIt() throws JournalRecordMapperException {
    // given
    var incomingRecordId = uuid();
    var context = updateContext(MARC_BIBLIOGRAPHIC, marcRecord(), incomingRecordId);
    context.put(DataImportContextKeys.CENTRAL_TENANT_ID, "mobius");

    // when
    var journalRecords = buildUpdateRecords(context, MARC_BIBLIOGRAPHIC);

    // then
    assertThat(journalRecords).hasSize(2);
    assertThat(journalRecords.get(0))
      .returns(incomingRecordId, from(JournalRecord::getSourceId))
      .returns(1, from(JournalRecord::getSourceRecordOrder))
      .returns("mobius", from(JournalRecord::getTenantId))
      .returns(MARC_BIBLIOGRAPHIC, from(JournalRecord::getEntityType))
      .returns(UPDATE, from(JournalRecord::getActionType))
      .returns(COMPLETED, from(JournalRecord::getActionStatus));
    assertThat(journalRecords.get(1))
      .returns(INSTANCE, from(JournalRecord::getEntityType))
      .returns(UPDATE, from(JournalRecord::getActionType))
      .returns(COMPLETED, from(JournalRecord::getActionStatus));
  }

  @Test
  @DisplayName("should build MARC bib and instance journal records when a MARC bib is updated")
  void shouldBuildMarcBibAndInstanceRecords_whenMarcBibUpdated() throws JournalRecordMapperException {
    // given
    var incomingRecordId = uuid();
    var record = marcRecord();
    var context = updateContext(MARC_BIBLIOGRAPHIC, record, incomingRecordId);

    // when
    var journalRecords = buildUpdateRecords(context, MARC_BIBLIOGRAPHIC);

    // then
    assertThat(journalRecords).hasSize(2);
    assertUpdateRecord(journalRecords.get(0), record, incomingRecordId, MARC_BIBLIOGRAPHIC);
    assertThat(journalRecords.get(1).getEntityType()).isEqualTo(INSTANCE);
  }

  @ParameterizedTest
  @EnumSource(value = JournalRecord.EntityType.class, names = {"MARC_AUTHORITY", "MARC_HOLDINGS"})
  @DisplayName("should build a single journal record when a MARC authority or holdings is updated")
  void shouldBuildSingleRecord_whenMarcAuthorityOrHoldingsUpdated(JournalRecord.EntityType entityType)
    throws JournalRecordMapperException {
    // given
    var incomingRecordId = uuid();
    var record = marcRecord();
    var context = updateContext(entityType, record, incomingRecordId);

    // when
    var journalRecords = buildUpdateRecords(context, entityType);

    // then
    assertThat(journalRecords).hasSize(1);
    assertUpdateRecord(journalRecords.getFirst(), record, incomingRecordId, entityType);
  }

  @Test
  @DisplayName("should build MARC authority and authority journal records when a MARC authority is deleted")
  void shouldBuildAuthorityRecords_whenMarcAuthorityDeleted() throws JournalRecordMapperException {
    // given
    var matchedId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var authorityId = uuid();
    var context = recordContext(MARC_AUTHORITY, snapshotId, incomingRecordId);
    context.put(DELETED_MARC_AUTHORITY_KEY, recordJson(snapshotId).put("matchedId", matchedId).encode());
    context.put(DataImportContextKeys.AUTHORITY_RECORD_ID, authorityId);

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_SRS_MARC_AUTHORITY_RECORD_DELETED", context), DELETE, MARC_AUTHORITY, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(2);
    assertDatedRecord(journalRecords.get(0), snapshotId, incomingRecordId, MARC_AUTHORITY, DELETE, COMPLETED)
      .returns(matchedId, from(JournalRecord::getEntityId));
    assertDatedRecord(journalRecords.get(1), snapshotId, incomingRecordId, AUTHORITY, DELETE, COMPLETED)
      .returns(authorityId, from(JournalRecord::getEntityId));
  }

  private static Record marcRecord() {
    return new Record()
      .withId(uuid())
      .withSnapshotId(uuid())
      .withMatchedId(uuid())
      .withOrder(1);
  }

  private static HashMap<String, String> updateContext(JournalRecord.EntityType recordType, Record record,
                                                       String incomingRecordId) {
    return new HashMap<>(Map.of(
      recordType.value(), Json.encode(record),
      DataImportContextKeys.INCOMING_RECORD_ID, incomingRecordId));
  }

  private static List<JournalRecord> buildUpdateRecords(HashMap<String, String> context,
                                                        JournalRecord.EntityType entityType)
    throws JournalRecordMapperException {
    return JournalUtil.buildJournalRecordsByEvent(
      payload(DI_SRS_MARC_BIB_RECORD_UPDATED.value(), context), UPDATE, entityType, COMPLETED);
  }

  private static void assertUpdateRecord(JournalRecord actual, Record record, String incomingRecordId,
                                         JournalRecord.EntityType entityType) {
    assertThat(actual)
      .returns(incomingRecordId, from(JournalRecord::getSourceId))
      .returns(1, from(JournalRecord::getSourceRecordOrder))
      .returns(record.getMatchedId(), from(JournalRecord::getEntityId))
      .returns(entityType, from(JournalRecord::getEntityType))
      .returns(UPDATE, from(JournalRecord::getActionType))
      .returns(COMPLETED, from(JournalRecord::getActionStatus));
  }
}
