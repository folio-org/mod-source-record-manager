package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.from;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.COMPLETED;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.ERROR;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.CREATE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.services.JournalEventFixture.assertDatedRecord;
import static org.folio.services.JournalEventFixture.assertRecordFields;
import static org.folio.services.JournalEventFixture.entityJson;
import static org.folio.services.JournalEventFixture.holdingsJson;
import static org.folio.services.JournalEventFixture.jsonArray;
import static org.folio.services.JournalEventFixture.payload;
import static org.folio.services.JournalEventFixture.recordContext;
import static org.folio.services.JournalEventFixture.uuid;

import io.vertx.core.json.JsonObject;
import java.util.HashMap;
import java.util.List;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class JournalUtilItemEventTest {

  @Test
  @DisplayName("should take the instance id from the instance when building an item journal record")
  void shouldBuildItemJournalRecord_whenInstanceIsPopulated() throws JournalRecordMapperException {
    // given
    var itemId = uuid();
    var itemHrid = uuid();
    var instanceId = uuid();
    var holdingsId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(ITEM.value(), jsonArray(itemJson(itemId, itemHrid, "holdingsRecordId", holdingsId)));
    context.put(INSTANCE.value(), entityJson(instanceId, uuid()).encode());

    // when
    var journalRecords = buildItemRecords("DI_INVENTORY_ITEM_CREATED", context, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertItemRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, itemId, itemHrid, instanceId, holdingsId);
  }

  @Test
  @DisplayName("should take the instance id from the holdings when the instance is not populated")
  void shouldBuildItemJournalRecord_whenInstanceIsNotPopulated() throws JournalRecordMapperException {
    // given
    var itemId = uuid();
    var itemHrid = uuid();
    var instanceId = uuid();
    var holdingsId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(ITEM.value(), jsonArray(itemJson(itemId, itemHrid, "holdingsRecordId", holdingsId)));
    context.put(HOLDINGS.value(), jsonArray(holdingsJson(holdingsId, uuid(), instanceId)));

    // when
    var journalRecords = buildItemRecords("DI_INVENTORY_ITEM_CREATED", context, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertItemRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, itemId, itemHrid, instanceId, holdingsId);
  }

  @Test
  @DisplayName("should build a journal record per item when multiple items are created and instance is populated")
  void shouldBuildJournalRecordPerItem_whenInstanceIsPopulated() throws JournalRecordMapperException {
    // given
    var firstItemId = uuid();
    var firstItemHrid = uuid();
    var firstHoldingsId = uuid();
    var secondItemId = uuid();
    var secondItemHrid = uuid();
    var secondHoldingsId = uuid();
    var instanceId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(ITEM.value(), jsonArray(
      itemJson(firstItemId, firstItemHrid, "holdingsRecordId", firstHoldingsId),
      itemJson(secondItemId, secondItemHrid, "holdingId", secondHoldingsId)));
    context.put(INSTANCE.value(), entityJson(instanceId, uuid()).encode());

    // when
    var journalRecords = buildItemRecords("DI_INVENTORY_ITEM_CREATED", context, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(2);
    assertItemRecord(journalRecords.get(0), snapshotId, incomingRecordId, firstItemId, firstItemHrid, instanceId,
      firstHoldingsId);
    assertItemRecord(journalRecords.get(1), snapshotId, incomingRecordId, secondItemId, secondItemHrid, instanceId,
      secondHoldingsId);
  }

  @Test
  @DisplayName("should build a journal record per item when items share a holdings and instance is not populated")
  void shouldBuildJournalRecordPerItem_whenItemsShareHoldingsAndInstanceIsNotPopulated()
    throws JournalRecordMapperException {
    // given
    var firstItemId = uuid();
    var firstItemHrid = uuid();
    var secondItemId = uuid();
    var secondItemHrid = uuid();
    var instanceId = uuid();
    var holdingsId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(ITEM.value(), jsonArray(
      itemJson(firstItemId, firstItemHrid, "holdingsRecordId", holdingsId),
      itemJson(secondItemId, secondItemHrid, "holdingId", holdingsId)));
    context.put(HOLDINGS.value(), jsonArray(holdingsJson(holdingsId, uuid(), instanceId)));

    // when
    var journalRecords = buildItemRecords("DI_INVENTORY_ITEM_CREATED", context, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(2);
    assertItemRecord(journalRecords.get(0), snapshotId, incomingRecordId, firstItemId, firstItemHrid, instanceId,
      holdingsId);
    assertItemRecord(journalRecords.get(1), snapshotId, incomingRecordId, secondItemId, secondItemHrid, instanceId,
      holdingsId);
  }

  @Test
  @DisplayName("should add an error journal record per item error when multiple errors exist")
  void shouldBuildErrorJournalRecords_whenMultipleItemErrorsExist() throws JournalRecordMapperException {
    // given
    var itemId = uuid();
    var itemHrid = uuid();
    var instanceId = uuid();
    var holdingsId = uuid();
    var firstErrorId = uuid();
    var secondErrorId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(ITEM.value(), jsonArray(itemJson(itemId, itemHrid, "holdingsRecordId", holdingsId)));
    context.put(INSTANCE.value(), entityJson(instanceId, uuid()).encode());
    context.put("ERRORS", itemErrors(holdingsId, firstErrorId, secondErrorId));

    // when
    var journalRecords = buildItemRecords("DI_INVENTORY_ITEM_CREATED", context, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(3);
    assertItemRecord(journalRecords.get(0), snapshotId, incomingRecordId, itemId, itemHrid, instanceId, holdingsId);
    assertDatedRecord(journalRecords.get(1), snapshotId, incomingRecordId, ITEM, CREATE, ERROR)
      .returns(firstErrorId, from(JournalRecord::getEntityId))
      .returns("Testing first error message!", from(JournalRecord::getError))
      .returns(holdingsId, from(JournalRecord::getHoldingsId));
    assertRecordFields(journalRecords.get(2), snapshotId, incomingRecordId, ITEM, CREATE, ERROR)
      .returns(secondErrorId, from(JournalRecord::getEntityId))
      .returns(holdingsId, from(JournalRecord::getHoldingsId));
  }

  @Test
  @DisplayName("should build a single error journal record when DI_ERROR occurs during a multiple item import")
  void shouldBuildSingleErrorJournalRecord_whenDiErrorDuringMultipleImport() throws JournalRecordMapperException {
    // given
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var errors = jsonArray(
      errorJson(uuid(), "Testing first error message!"),
      errorJson(uuid(), "Testing second error message!"));
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(ITEM.value(), jsonArray(itemJson(uuid(), uuid(), "holdingId", uuid())));
    context.put(INSTANCE.value(), entityJson(uuid(), uuid()).encode());
    context.put(DataImportContextKeys.ERROR, errors);

    // when
    var journalRecords = buildItemRecords("DI_ERROR", context, ERROR);

    // then
    assertThat(journalRecords).hasSize(1);
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, ITEM, CREATE, ERROR)
      .returns(errors, from(JournalRecord::getError));
  }

  private static JsonObject itemJson(String id, String hrid, String holdingsKey, String holdingsId) {
    return entityJson(id, hrid).put(holdingsKey, holdingsId);
  }

  private static JsonObject errorJson(String id, String message) {
    return new JsonObject()
      .put("id", id)
      .put("error", message);
  }

  private static String itemErrors(String holdingsId, String firstErrorId, String secondErrorId) {
    return jsonArray(
      errorJson(firstErrorId, "Testing first error message!").put("holdingId", holdingsId),
      errorJson(secondErrorId, "Testing second error message!").put("holdingId", holdingsId));
  }

  private static List<JournalRecord> buildItemRecords(String eventType, HashMap<String, String> context,
                                                      JournalRecord.ActionStatus status)
    throws JournalRecordMapperException {
    return JournalUtil.buildJournalRecordsByEvent(payload(eventType, context), CREATE, ITEM, status);
  }

  private static void assertItemRecord(JournalRecord actual, String snapshotId, String incomingRecordId,
                                       String itemId, String itemHrid, String instanceId, String holdingsId) {
    assertDatedRecord(actual, snapshotId, incomingRecordId, ITEM, CREATE, COMPLETED)
      .returns(itemId, from(JournalRecord::getEntityId))
      .returns(itemHrid, from(JournalRecord::getEntityHrId))
      .returns(instanceId, from(JournalRecord::getInstanceId))
      .returns(holdingsId, from(JournalRecord::getHoldingsId));
  }
}
