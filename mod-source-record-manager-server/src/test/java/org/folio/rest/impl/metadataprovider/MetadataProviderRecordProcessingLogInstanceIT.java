package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MODIFY;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.PO_LINE;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

import java.util.UUID;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Job log entries describing instances and order lines.
 */
class MetadataProviderRecordProcessingLogInstanceIT extends MetadataProviderRecordProcessingLogTestBase {

  @DisplayName("should return instance discarded when instance was not matched")
  @Test
  void shouldReturnInstanceDiscarded_whenInstanceWasNotMatched() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).created(MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, INSTANCE).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].error", emptyOrNullString());
  }

  @DisplayName("should return instance discarded when instance creation failed")
  @Test
  void shouldReturnInstanceDiscarded_whenInstanceCreationFailed() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).failed("error msg").build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedInstanceInfo.error", not(emptyOrNullString()));
  }

  @DisplayName("should return instance created when marc modify")
  @Test
  void shouldReturnInstanceCreated_whenMarcModify() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();
    String instanceEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .action(MODIFY, MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).updated(INSTANCE).entity(instanceEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INSTANCE).entity(instanceEntityId, "in00000000001").title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return po line created when marc create")
  @Test
  void shouldReturnPoLineCreated_whenMarcCreate() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(PO_LINE).entity("poLineEntityID", null).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].relatedPoLineInfo.actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return instance created when instance non match and created")
  @Test
  void shouldReturnInstanceCreated_whenInstanceNonMatchAndCreated() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String instanceId = UUID.randomUUID().toString();
    String marcBibId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, INSTANCE).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).entity(instanceId, null).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordType", is(MARC_BIBLIOGRAPHIC.value()))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[0].sourceRecordId", is(marcBibId))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return po line with order id when marc create record processing log DTO collection")
  @Test
  void shouldReturnPoLineWithOrderId_whenMarcCreateRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String orderId = UUID.randomUUID().toString();
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(PO_LINE).entity("poLineEntityID", null).error("Test error").orderId(orderId).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[0].relatedPoLineInfo", notNullValue())
      .body("entries[0].relatedPoLineInfo.orderId", is(orderId))
      .body("entries[0].relatedPoLineInfo.error", is("Test error"));
  }

  @DisplayName(
    "should return one instance id when marc bib updated and instance updated record processing log DTO collection")
  @Test
  void shouldReturnOneInstanceId_whenMarcBibUpdatedAndInstanceUpdatedRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();

    String marcBibAndInstanceUpdateSourceRecordId = UUID.randomUUID().toString();

    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, marcBibAndInstanceUpdateSourceRecordId)
        .updated(INSTANCE).entity("instanceEntityID", "in00000000001").build(),
      journalRecord(jobId, marcBibAndInstanceUpdateSourceRecordId)
        .updated(INSTANCE).entity("instanceEntityID", "in00000000001").build(),
      journalRecord(jobId, marcBibAndInstanceUpdateSourceRecordId)
        .action(MODIFY, MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(marcBibAndInstanceUpdateSourceRecordId))
      .body("entries[0].error", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.idList.size()", is(1))
      .body("entries[0].relatedInstanceInfo.hridList.size()", is(1))
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString());
  }

  @DisplayName("should return correct instance title")
  @Test
  void shouldReturnCorrectInstanceTitle() {
    // given
    var jobId = createJobExecutionId();
    var sourceRecordId = UUID.randomUUID().toString();
    var entityId = UUID.randomUUID().toString();
    var instanceTitle = "instance title";
    var sourceTitle = "source title";

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(entityId, null).title(instanceTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, INSTANCE).entity(entityId, null).title(instanceTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, INSTANCE).title(sourceTitle).build(),
      journalRecord(jobId, sourceRecordId).updated(INSTANCE).title(instanceTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(instanceTitle));
  }

  @DisplayName(
    "should return empty marc bib error and instance discarded when instance creation failed record processing log DT"
    + "O collection")
  @Test
  void shouldReturnEmptyMarcBibErrorAndInstanceDiscarded_whenInstanceCreationFailedRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String entityId = UUID.randomUUID().toString();
    String entityHrid = "001";
    String marcBibEntityId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, entityHrid).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).entity(entityId, entityHrid).failed("error msg").build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].error", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.idList[0]", is(entityId))
      .body("entries[0].relatedInstanceInfo.hridList[0]", is(entityHrid))
      .body("entries[0].relatedInstanceInfo.error", is("error msg"));
  }

  @DisplayName(
    "should return central tenant id for marc record and instance when it is saved in journal record record processin"
    + "g log DTO collection")
  @Test
  void shouldReturnCentralTenantIdForMarcRecordAndInstance_whenItIsSavedInJournalRecordRecordProcessingLogDtoCollection(
  ) {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String instanceId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String expectedCentralTenantId = "mobius";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId)
        .updated(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle)
        .tenantId(expectedCentralTenantId).build(),
      journalRecord(jobId, sourceRecordId)
        .updated(INSTANCE).entity(instanceId, "in00000000001").tenantId(expectedCentralTenantId).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].sourceRecordTenantId", is(expectedCentralTenantId))
      .body("entries[0].relatedInstanceInfo.idList[0]", is(instanceId))
      .body("entries[0].relatedInstanceInfo.tenantId", is(expectedCentralTenantId))
      .body("entries[0].error", emptyOrNullString());
  }
}
