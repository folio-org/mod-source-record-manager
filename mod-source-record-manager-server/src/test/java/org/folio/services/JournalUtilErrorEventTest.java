package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.from;
import static org.assertj.core.api.Assertions.tuple;
import static org.folio.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.COMPLETED;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.ERROR;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.CREATE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.DELETE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.services.JournalEventFixture.assertDatedRecord;
import static org.folio.services.JournalEventFixture.entityJson;
import static org.folio.services.JournalEventFixture.payload;
import static org.folio.services.JournalEventFixture.recordContext;
import static org.folio.services.JournalEventFixture.recordJson;
import static org.folio.services.JournalEventFixture.uuid;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.assertj.core.api.ObjectAssert;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class JournalUtilErrorEventTest {

  private static final String ERROR_MESSAGE = "Something Happened";

  @Test
  @DisplayName("should build a journal record with order zero when the context has no record")
  void shouldBuildJournalRecord_whenContextHasNoRecord() throws JournalRecordMapperException {
    // given
    var jobExecutionId = uuid();
    var context = new HashMap<>(Map.of(DataImportContextKeys.ERROR, ERROR_MESSAGE));
    var eventPayload = payload(DI_ERROR.value(), context).withJobExecutionId(jobExecutionId);

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(eventPayload,
      CREATE, JournalRecord.EntityType.EDIFACT, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertErrorRecord(journalRecords.getFirst(), jobExecutionId, JournalRecord.EntityType.EDIFACT, CREATE, COMPLETED)
      .returns(0, from(JournalRecord::getSourceRecordOrder))
      .doesNotReturn(null, from(JournalRecord::getActionDate));
  }

  @Test
  @DisplayName("should build an error journal record when instance creation fails without an instance")
  void shouldBuildErrorJournalRecord_whenInstanceIsAbsent() throws JournalRecordMapperException {
    // given
    var jobExecutionId = uuid();
    var context = errorContext(jobExecutionId);

    // when
    var journalRecords = buildInstanceErrorRecords(jobExecutionId, context, CREATE);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertErrorRecord(journalRecords.getFirst(), jobExecutionId, INSTANCE, CREATE, ERROR)
      .returns(1, from(JournalRecord::getSourceRecordOrder))
      .doesNotReturn(null, from(JournalRecord::getActionDate));
  }

  @ParameterizedTest
  @EnumSource(value = JournalRecord.ActionType.class, names = {"UPDATE", "CREATE"})
  @DisplayName("should build instance and MARC bib error records when instance create or update fails")
  void shouldBuildInstanceAndMarcBibErrorRecords_whenInstanceCreateOrUpdateFails(JournalRecord.ActionType action)
    throws JournalRecordMapperException {
    // given
    var jobExecutionId = uuid();
    var context = errorContext(jobExecutionId);
    context.put(INSTANCE.value(), entityJson(uuid(), uuid()).encode());

    // when
    var journalRecords = buildInstanceErrorRecords(jobExecutionId, context, action);

    // then
    assertThat(journalRecords).hasSize(2);
    assertErrorRecord(journalRecords.get(0), jobExecutionId, INSTANCE, action, ERROR);
    assertErrorRecord(journalRecords.get(1), jobExecutionId, MARC_BIBLIOGRAPHIC, action, ERROR);
  }

  @Test
  @DisplayName("should not build a MARC bib error record when the failed instance action is not create or update")
  void shouldBuildOnlyInstanceErrorRecord_whenInstanceDeleteFails() throws JournalRecordMapperException {
    // given
    var jobExecutionId = uuid();
    var context = errorContext(jobExecutionId);
    context.put(INSTANCE.value(), entityJson(uuid(), uuid()).encode());

    // when
    var journalRecords = buildInstanceErrorRecords(jobExecutionId, context, DELETE);

    // then
    assertThat(journalRecords).hasSize(1);
    assertErrorRecord(journalRecords.getFirst(), jobExecutionId, INSTANCE, DELETE, ERROR);
  }

  @Test
  @DisplayName("should build a non-match error record when the matched number is not available")
  void shouldBuildNonMatchErrorRecord_whenMatchedNumberIsNotAvailable() throws JournalRecordMapperException {
    // given
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(DataImportContextKeys.ERROR, "matching error message");

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_ERROR", context), NON_MATCH, ITEM, ERROR);

    // then
    assertThat(journalRecords).hasSize(1);
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, ITEM, NON_MATCH, ERROR)
      .returns("matching error message", from(JournalRecord::getError));
  }

  @Test
  @DisplayName("should build MARC authority and authority error records when MARC authority deletion fails")
  void shouldBuildAuthorityErrorRecords_whenMarcAuthorityDeletionFails() throws JournalRecordMapperException {
    // given
    var errorMessage = "Error while deleting MARC record, record is not found";
    var context = recordContext(MARC_AUTHORITY, uuid(), uuid());
    context.put(DataImportContextKeys.ERROR, errorMessage);

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload(DI_ERROR.value(), context), DELETE, MARC_AUTHORITY, ERROR);

    // then
    assertThat(journalRecords)
      .extracting(JournalRecord::getEntityType, JournalRecord::getActionType, JournalRecord::getActionStatus,
        JournalRecord::getError, JournalRecord::getEntityId)
      .containsExactly(
        tuple(MARC_AUTHORITY, DELETE, ERROR, errorMessage, null),
        tuple(AUTHORITY, DELETE, ERROR, errorMessage, null));
  }

  private static HashMap<String, String> errorContext(String jobExecutionId) {
    return new HashMap<>(Map.of(
      DataImportContextKeys.ERROR, ERROR_MESSAGE,
      MARC_BIBLIOGRAPHIC.value(), recordJson(jobExecutionId).encode()));
  }

  private static List<JournalRecord> buildInstanceErrorRecords(String jobExecutionId, HashMap<String, String> context,
                                                               JournalRecord.ActionType action)
    throws JournalRecordMapperException {
    var eventPayload = payload(DI_ERROR.value(), context).withJobExecutionId(jobExecutionId);
    return JournalUtil.buildJournalRecordsByEvent(eventPayload, action, INSTANCE, ERROR);
  }

  private static ObjectAssert<JournalRecord> assertErrorRecord(JournalRecord actual, String jobExecutionId,
                                                               JournalRecord.EntityType entityType,
                                                               JournalRecord.ActionType actionType,
                                                               JournalRecord.ActionStatus actionStatus) {
    return assertThat(actual)
      .returns(ERROR_MESSAGE, from(JournalRecord::getError))
      .returns(jobExecutionId, from(JournalRecord::getJobExecutionId))
      .returns(entityType, from(JournalRecord::getEntityType))
      .returns(actionType, from(JournalRecord::getActionType))
      .returns(actionStatus, from(JournalRecord::getActionStatus));
  }
}
