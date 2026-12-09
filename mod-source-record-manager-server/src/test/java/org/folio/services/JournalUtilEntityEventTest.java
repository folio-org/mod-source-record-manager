package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.from;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.COMPLETED;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.CREATE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.UPDATE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.PO_LINE;
import static org.folio.services.JournalEventFixture.CURRENT_EVENT_TYPE;
import static org.folio.services.JournalEventFixture.assertDatedRecord;
import static org.folio.services.JournalEventFixture.entityJson;
import static org.folio.services.JournalEventFixture.payload;
import static org.folio.services.JournalEventFixture.recordContext;
import static org.folio.services.JournalEventFixture.recordJson;
import static org.folio.services.JournalEventFixture.uuid;

import io.vertx.core.json.JsonObject;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class JournalUtilEntityEventTest {

  @Test
  @DisplayName("should build an instance journal record when an instance is created")
  void shouldBuildInstanceJournalRecord_whenInstanceCreated() throws JournalRecordMapperException {
    // given
    var instanceId = uuid();
    var instanceHrid = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(INSTANCE.value(), entityJson(instanceId, instanceHrid).encode());

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_INVENTORY_INSTANCE_CREATED", context), CREATE, INSTANCE, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, INSTANCE, CREATE, COMPLETED)
      .returns(instanceId, from(JournalRecord::getEntityId))
      .returns(instanceHrid, from(JournalRecord::getEntityHrId));
  }

  @Test
  @DisplayName("should build two journal records when a completed event follows instance creation")
  void shouldBuildTwoJournalRecords_whenCompletedEventFollowsInstanceCreation() throws JournalRecordMapperException {
    // given
    var instanceId = uuid();
    var instanceHrid = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(INSTANCE.value(), entityJson(instanceId, instanceHrid).encode());
    context.put(CURRENT_EVENT_TYPE, "DI_INVENTORY_INSTANCE_CREATED");

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_COMPLETED", context), CREATE, INSTANCE, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(2);
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, INSTANCE, CREATE, COMPLETED)
      .returns(instanceId, from(JournalRecord::getEntityId))
      .returns(instanceHrid, from(JournalRecord::getEntityHrId));
  }

  @Test
  @DisplayName("should build an authority journal record without HRID when an authority is created")
  void shouldBuildAuthorityJournalRecordWithoutHrid_whenAuthorityCreated() throws JournalRecordMapperException {
    // given
    var authorityId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(AUTHORITY.value(), new JsonObject().put("id", authorityId).encode());

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_COMPLETED", context), CREATE, AUTHORITY, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, AUTHORITY, CREATE, COMPLETED)
      .returns(authorityId, from(JournalRecord::getEntityId))
      .returns(null, from(JournalRecord::getEntityHrId));
  }

  @Test
  @DisplayName("should throw a mapper exception when the instance in the context is not valid JSON")
  void shouldThrowMapperException_whenInstanceIsInvalid() {
    // given
    var context = new HashMap<>(Map.of(
      INSTANCE.value(), "test",
      MARC_BIBLIOGRAPHIC.value(), recordJson(uuid()).encode()));
    var eventPayload = payload("DI_INVENTORY_INSTANCE_CREATED", context);

    // when // then
    assertThatThrownBy(() -> JournalUtil.buildJournalRecordsByEvent(eventPayload, CREATE, INSTANCE, COMPLETED))
      .isInstanceOf(JournalRecordMapperException.class);
  }

  @Test
  @DisplayName("should build an instance journal record when the instance is absent from the context")
  void shouldBuildInstanceJournalRecord_whenEntityIsAbsent() throws JournalRecordMapperException {
    // given
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_INVENTORY_INSTANCE_CREATED", context), CREATE, INSTANCE, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, INSTANCE, CREATE, COMPLETED);
  }

  @Test
  @DisplayName("should build a PO line journal record with order id when an order is created")
  void shouldBuildPoLineJournalRecord_whenOrderCreated() throws JournalRecordMapperException {
    // given
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var entityId = uuid();
    var purchaseOrderId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(PO_LINE.value(), new JsonObject().put("id", entityId).put("purchaseOrderId", purchaseOrderId).encode());
    var eventPayload = payload("DI_COMPLETED", context)
      .withEventsChain(Collections.singletonList("DI_ORDER_CREATED"));

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(eventPayload, CREATE, PO_LINE, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, PO_LINE, CREATE, COMPLETED)
      .returns(entityId, from(JournalRecord::getEntityId))
      .returns(purchaseOrderId, from(JournalRecord::getOrderId));
  }

  @ParameterizedTest(name = "MARC bib created flag = {0}")
  @CsvSource({"true, CREATE", "false, UPDATE"})
  @DisplayName("should build updated instance and MARC bib journal records according to the MARC bib created flag")
  void shouldBuildInstanceAndMarcBibRecords_whenInstanceUpdated(String marcBibCreated,
                                                                JournalRecord.ActionType marcBibAction)
    throws JournalRecordMapperException {
    // given
    var instanceId = uuid();
    var instanceHrid = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(INSTANCE.value(), entityJson(instanceId, instanceHrid).encode());
    context.put(DataImportContextKeys.MARC_BIB_RECORD_CREATED, marcBibCreated);
    context.put(CURRENT_EVENT_TYPE, "DI_INVENTORY_INSTANCE_UPDATED");

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_COMPLETED", context), UPDATE, INSTANCE, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(2);
    assertDatedRecord(journalRecords.get(0), snapshotId, incomingRecordId, INSTANCE, UPDATE, COMPLETED)
      .returns(instanceId, from(JournalRecord::getEntityId))
      .returns(instanceHrid, from(JournalRecord::getEntityHrId));
    assertThat(journalRecords.get(1))
      .returns(marcBibAction, from(JournalRecord::getActionType))
      .returns(COMPLETED, from(JournalRecord::getActionStatus))
      .returns(MARC_BIBLIOGRAPHIC, from(JournalRecord::getEntityType));
  }
}
