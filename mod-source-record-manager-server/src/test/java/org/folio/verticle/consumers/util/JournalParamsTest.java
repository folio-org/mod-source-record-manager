package org.folio.verticle.consumers.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_COMPLETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ORDER_CREATED_READY_FOR_POST_PROCESSING;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_PENDING_ORDER_CREATED;

import io.vertx.core.json.JsonObject;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import org.folio.DataImportEventPayload;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class JournalParamsTest {

  private final DataImportEventPayload eventPayload = new DataImportEventPayload();

  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({
    "MARC_HOLDINGS, MARC_HOLDINGS",
    "MARC_BIBLIOGRAPHIC, MARC_BIBLIOGRAPHIC",
    "EDIFACT_INVOICE, EDIFACT",
    "MARC_AUTHORITY, MARC_AUTHORITY"
  })
  @DisplayName("should return create error params when DI_ERROR context contains the record")
  void shouldReturnCreateErrorParams_whenErrorContextContainsRecord(EntityType contextKey,
                                                                    JournalRecord.EntityType expectedEntityType) {
    // given
    eventPayload.setEventType(DI_ERROR.value());
    putIntoContext(contextKey.value());

    // when
    var journalParams = getJournalParams();

    // then
    assertParams(journalParams, expectedEntityType, JournalRecord.ActionType.CREATE,
      JournalRecord.ActionStatus.ERROR);
  }

  @ParameterizedTest(name = "{0} -> {1} {2}")
  @CsvSource({
    "DI_SRS_MARC_HOLDING_RECORD_CREATED, MARC_HOLDINGS, CREATE",
    "DI_INCOMING_MARC_BIB_RECORD_PARSED, MARC_BIBLIOGRAPHIC, CREATE",
    "DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED, ORDER, CREATE",
    "DI_INCOMING_EDIFACT_RECORD_PARSED, EDIFACT, CREATE",
    "DI_INVENTORY_HOLDINGS_CREATED_READY_FOR_POST_PROCESSING, HOLDINGS, CREATE",
    "DI_INVENTORY_HOLDINGS_UPDATED_READY_FOR_POST_PROCESSING, HOLDINGS, UPDATE",
    "DI_INVENTORY_AUTHORITY_CREATED_READY_FOR_POST_PROCESSING, AUTHORITY, CREATE",
    "DI_INVENTORY_AUTHORITY_UPDATED_READY_FOR_POST_PROCESSING, AUTHORITY, UPDATE",
    "DI_SRS_MARC_AUTHORITY_RECORD_MODIFIED_READY_FOR_POST_PROCESSING, AUTHORITY, UPDATE",
    "DI_SRS_MARC_HOLDINGS_RECORD_MODIFIED_READY_FOR_POST_PROCESSING, HOLDINGS, UPDATE"
  })
  @DisplayName("should return error params according to the last event in the chain")
  void shouldReturnErrorParams_whenErrorEventChainEndsWithEvent(DataImportEventTypes lastEvent,
                                                                JournalRecord.EntityType expectedEntityType,
                                                                JournalRecord.ActionType expectedActionType) {
    // given
    eventPayload.setEventType(DI_ERROR.value());
    eventPayload.setEventsChain(List.of(lastEvent.value()));

    // when
    var journalParams = getJournalParams();

    // then
    assertParams(journalParams, expectedEntityType, expectedActionType, JournalRecord.ActionStatus.ERROR);
  }

  @ParameterizedTest(name = "{0} after {1} -> {2}")
  @CsvSource({
    "MARC_BIBLIOGRAPHIC, DI_MARC_FOR_UPDATE_RECEIVED, UPDATE",
    "MARC_HOLDINGS, DI_MARC_FOR_UPDATE_RECEIVED, UPDATE",
    "MARC_AUTHORITY, DI_MARC_FOR_UPDATE_RECEIVED, UPDATE",
    "MARC_AUTHORITY, DI_MARC_FOR_DELETE_RECEIVED, DELETE"
  })
  @DisplayName("should return update or delete error params when MARC was received for update or delete")
  void shouldReturnErrorParams_whenErrorFollowsMarcForUpdateOrDelete(JournalRecord.EntityType entityType,
                                                                     DataImportEventTypes lastEvent,
                                                                     JournalRecord.ActionType expectedActionType) {
    // given
    eventPayload.setEventType(DI_ERROR.value());
    putIntoContext(entityType.value());
    eventPayload.setEventsChain(List.of(lastEvent.value()));

    // when
    var journalParams = getJournalParams();

    // then
    assertParams(journalParams, entityType, expectedActionType, JournalRecord.ActionStatus.ERROR);
  }

  @ParameterizedTest(name = "{0} after {1} -> {2}")
  @CsvSource({
    "MARC_HOLDINGS, DI_SRS_MARC_HOLDING_RECORD_CREATED, CREATE",
    "PO_LINE, DI_ORDER_CREATED, CREATE",
    "MARC_AUTHORITY, DI_SRS_MARC_AUTHORITY_RECORD_DELETED, DELETE"
  })
  @DisplayName("should return completed params according to the last event in the chain of DI_COMPLETED")
  void shouldReturnCompletedParams_whenCompletedEventChainEndsWithEvent(JournalRecord.EntityType entityType,
                                                                        DataImportEventTypes lastEvent,
                                                                        JournalRecord.ActionType expectedActionType) {
    // given
    eventPayload.setEventType(DI_COMPLETED.value());
    putIntoContext(entityType.value());
    eventPayload.setEventsChain(List.of(lastEvent.value()));

    // when
    var journalParams = getJournalParams();

    // then
    assertParams(journalParams, entityType, expectedActionType, JournalRecord.ActionStatus.COMPLETED);
  }

  @Test
  @DisplayName("should return empty result when DI_COMPLETED chain ends with an incorrect event type")
  void shouldReturnEmpty_whenCompletedEventChainEndsWithIncorrectEvent() {
    // given
    eventPayload.setEventType(DI_COMPLETED.value());
    putIntoContext(EntityType.MARC_HOLDINGS.value());
    eventPayload.setEventsChain(List.of("incorrect_event_type_name"));

    // when
    var journalParams = getJournalParams();

    // then
    assertThat(journalParams).isEmpty();
  }

  @Test
  @DisplayName("should return empty result when order is ready but no inventory record was created last")
  void shouldReturnEmpty_whenOrderReadyAndLastEventIsNotInventoryRecordCreated() {
    // given
    eventPayload.setEventType(DI_ORDER_CREATED_READY_FOR_POST_PROCESSING.value());
    eventPayload.setEventsChain(List.of(DI_PENDING_ORDER_CREATED.value()));

    // when
    var journalParams = getJournalParams();

    // then
    assertThat(journalParams).isEmpty();
  }

  @ParameterizedTest(name = "{0} -> {1} {2}")
  @CsvSource({
    "DI_SRS_MARC_HOLDING_RECORD_CREATED, MARC_HOLDINGS, CREATE",
    "DI_LOG_SRS_MARC_BIB_RECORD_UPDATED, MARC_BIBLIOGRAPHIC, UPDATE",
    "DI_LOG_SRS_MARC_BIB_RECORD_CREATED, MARC_BIBLIOGRAPHIC, CREATE",
    "DI_LOG_SRS_MARC_AUTHORITY_RECORD_CREATED, MARC_AUTHORITY, CREATE",
    "DI_SRS_MARC_AUTHORITY_RECORD_CREATED, MARC_AUTHORITY, CREATE",
    "DI_INVENTORY_ITEM_NOT_MATCHED, ITEM, NON_MATCH",
    "DI_INVENTORY_ITEM_UPDATED, ITEM, UPDATE",
    "DI_INVENTORY_ITEM_CREATED, ITEM, CREATE",
    "DI_INVENTORY_HOLDING_NOT_MATCHED, HOLDINGS, NON_MATCH",
    "DI_INVENTORY_HOLDING_UPDATED, HOLDINGS, UPDATE",
    "DI_INVENTORY_HOLDING_CREATED, HOLDINGS, CREATE",
    "DI_INVENTORY_AUTHORITY_CREATED, AUTHORITY, CREATE",
    "DI_INVENTORY_AUTHORITY_UPDATED, AUTHORITY, UPDATE",
    "DI_INVENTORY_AUTHORITY_NOT_MATCHED, AUTHORITY, NON_MATCH",
    "DI_INVENTORY_INSTANCE_NOT_MATCHED, INSTANCE, NON_MATCH",
    "DI_INVENTORY_INSTANCE_MATCHED, INSTANCE, MATCH",
    "DI_INVENTORY_INSTANCE_UPDATED, INSTANCE, UPDATE",
    "DI_SRS_MARC_BIB_RECORD_MODIFIED_READY_FOR_POST_PROCESSING, INSTANCE, UPDATE",
    "DI_INVENTORY_INSTANCE_CREATED, INSTANCE, CREATE",
    "DI_SRS_MARC_BIB_RECORD_NOT_MATCHED, MARC_BIBLIOGRAPHIC, NON_MATCH",
    "DI_SRS_MARC_AUTHORITY_RECORD_NOT_MATCHED, MARC_AUTHORITY, NON_MATCH",
    "DI_SRS_MARC_AUTHORITY_RECORD_MATCHED, MARC_AUTHORITY, MATCH",
    "DI_SRS_MARC_BIB_RECORD_MATCHED, MARC_BIBLIOGRAPHIC, MATCH",
    "DI_SRS_MARC_BIB_RECORD_MODIFIED, MARC_BIBLIOGRAPHIC, MODIFY",
    "DI_SRS_MARC_BIB_RECORD_UPDATED, MARC_BIBLIOGRAPHIC, UPDATE",
    "DI_SRS_MARC_HOLDINGS_RECORD_UPDATED, MARC_HOLDINGS, UPDATE",
    "DI_SRS_MARC_HOLDINGS_RECORD_MATCHED, MARC_HOLDINGS, MATCH"
  })
  @DisplayName("should return completed params according to the event type")
  void shouldReturnCompletedParams_whenEventTypeIsGiven(DataImportEventTypes eventType,
                                                        JournalRecord.EntityType expectedEntityType,
                                                        JournalRecord.ActionType expectedActionType) {
    // given
    eventPayload.setEventType(eventType.value());

    // when
    var journalParams = getJournalParams();

    // then
    assertParams(journalParams, expectedEntityType, expectedActionType, JournalRecord.ActionStatus.COMPLETED);
  }

  @Test
  @DisplayName("should throw exception when journal params name is not available")
  void shouldThrowException_whenJournalParamsNameIsNotAvailable() {
    // when, then
    assertThatThrownBy(() -> JournalParams.JournalParamsEnum.getValue("not available event"))
      .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({
    "DI_INVENTORY_INSTANCE_CREATED, INSTANCE",
    "DI_INVENTORY_HOLDING_CREATED, HOLDINGS",
    "DI_INVENTORY_ITEM_CREATED, ITEM"
  })
  @DisplayName("should return created params of the last inventory record when order is ready for post processing")
  void shouldReturnCreatedParams_whenOrderReadyAndInventoryRecordCreatedLast(
    DataImportEventTypes lastEvent, JournalRecord.EntityType expectedEntityType) {
    // given
    eventPayload.setEventType(DI_ORDER_CREATED_READY_FOR_POST_PROCESSING.value());
    eventPayload.setEventsChain(List.of(lastEvent.value()));

    // when
    var journalParams = getJournalParams();

    // then
    assertParams(journalParams, expectedEntityType, JournalRecord.ActionType.CREATE,
      JournalRecord.ActionStatus.COMPLETED);
  }

  @Test
  @DisplayName("should return PO line created params when event type is DI_PENDING_ORDER_CREATED")
  void shouldReturnPoLineCreatedParams_whenPendingOrderCreated() {
    // given
    eventPayload.setEventType(DI_PENDING_ORDER_CREATED.value());
    putIntoContext(JournalRecord.EntityType.PO_LINE.value());

    // when
    var journalParams = getJournalParams();

    // then
    assertParams(journalParams, JournalRecord.EntityType.PO_LINE, JournalRecord.ActionType.CREATE,
      JournalRecord.ActionStatus.COMPLETED);
  }

  private void putIntoContext(String key) {
    HashMap<String, String> context = new HashMap<>();
    context.put(key, new JsonObject().encode());
    eventPayload.setContext(context);
  }

  private Optional<JournalParams> getJournalParams() {
    return JournalParams.JournalParamsEnum.getValue(eventPayload.getEventType()).getJournalParams(eventPayload);
  }

  private static void assertParams(Optional<JournalParams> journalParams, JournalRecord.EntityType entityType,
                                   JournalRecord.ActionType actionType, JournalRecord.ActionStatus actionStatus) {
    assertThat(journalParams).get()
      .extracting(JournalParams::journalEntityType, JournalParams::journalActionType,
        JournalParams::journalActionStatus)
      .containsExactly(entityType, actionType, actionStatus);
  }
}
