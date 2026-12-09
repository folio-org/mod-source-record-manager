package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.PO_LINE;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.oneOf;

import io.restassured.response.ValidatableResponse;
import java.util.UUID;
import java.util.stream.IntStream;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.hamcrest.Matcher;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Job log entries describing holdings and items.
 */
class MetadataProviderRecordProcessingLogHoldingsItemIT extends MetadataProviderRecordProcessingLogTestBase {

  @DisplayName("should return one entry when with all multiple holdings two errors during multiple creation")
  @Test
  void shouldReturnOneEntry_whenWithAllMultipleHoldingsTwoErrorsDuringMultipleCreation() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    String instanceId = UUID.randomUUID().toString();
    String[] holdingsId = randomUuids(3);

    String errorMsg1 = "test error1";
    String errorMsg2 = "test error2";
    String emptyErrMessage = "";

    final Matcher<Object> expectedActionStatus = oneOf(ActionStatus.CREATED.value(), ActionStatus.DISCARDED.value());
    final Matcher<Object> expectedErrorMessage = oneOf(errorMsg1, errorMsg2, emptyErrMessage);

    saveInstanceWithOneCreatedAndTwoFailedHoldings(jobId, sourceRecordId, recordTitle, marcBibEntityId, instanceId,
      holdingsId, errorMsg1, errorMsg2);

    // when
    var entries = getEntries(jobId, 1);

    // then
    assertEntry(entries, jobId, sourceRecordId, recordTitle);
    entries.body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()));
    assertEachHoldingsIsOneOf(entries, holdingsId, expectedActionStatus, expectedErrorMessage);
  }

  @DisplayName("should return discarded for holdings when holdings matched and no other action")
  @Test
  void shouldReturnDiscardedForHoldings_whenHoldingsMatchedAndNoOtherAction() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String entityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).action(MATCH, HOLDINGS).entity(entityId, null).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(emptyOrNullString()))
      .body("entries[0].relatedHoldingsInfo.size()", is(1))
      .body("entries[0].relatedHoldingsInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return discarded for item when item matched and no other action")
  @Test
  void shouldReturnDiscardedForItem_whenItemMatchedAndNoOtherAction() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String entityId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).action(MATCH, ITEM).entity(entityId, null).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(emptyOrNullString()))
      .body("entries[0].relatedItemInfo.size()", is(1))
      .body("entries[0].relatedItemInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return holdings discarded when instance updated and holdings not matched")
  @Test
  void shouldReturnHoldingsDiscarded_whenInstanceUpdatedAndHoldingsNotMatched() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String instanceId = UUID.randomUUID().toString();
    String marcBibId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).action(MATCH, INSTANCE).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .updated(MARC_BIBLIOGRAPHIC).entity(marcBibId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).updated(INSTANCE).entity(instanceId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, HOLDINGS).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordType", is(MARC_BIBLIOGRAPHIC.value()))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.UPDATED.value()))
      .body("entries[0].sourceRecordId", is(marcBibId))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.UPDATED.value()))
      .body("entries[0].relatedHoldingsInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return instance id when holdings created record processing log DTO collection")
  @Test
  void shouldReturnInstanceId_whenHoldingsCreatedRecordProcessingLogDtoCollection() {
    // given
    var instanceJobId = createJobExecutionId();
    var holdingsJobId = createJobExecutionId();

    String instanceCreationSourceRecordId = UUID.randomUUID().toString();
    String holdingsCreationSourceRecordId = UUID.randomUUID().toString();

    String recordTitle = "test title";

    save(
      journalRecord(instanceJobId, instanceCreationSourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity("instanceMarcEntityID", null).title(recordTitle).build(),
      journalRecord(instanceJobId, instanceCreationSourceRecordId)
        .created(INSTANCE).entity("instanceEntityID", "in00000000001").build(),
      journalRecord(holdingsJobId, holdingsCreationSourceRecordId)
        .created(HOLDINGS).entity("holdingsEntityID", "ho00000000001").instanceId("instanceEntityID").build());

    // when & then
    getEntries(holdingsJobId, 1)
      .body("entries[0].jobExecutionId", is(holdingsJobId))
      .body("entries[0].incomingRecordId", is(holdingsCreationSourceRecordId))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].error", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.idList[0]", is("instanceEntityID"))
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].id", is("holdingsEntityID"))
      .body("entries[0].relatedHoldingsInfo[0].hrid", is("ho00000000001"))
      .body("entries[0].relatedHoldingsInfo[0].error", emptyOrNullString());
  }

  @DisplayName("should return holdings multiple when multiple holdings were processed")
  @Test
  void shouldReturnHoldingsMultiple_whenMultipleHoldingsWereProcessed() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String entityId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(entityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(HOLDINGS).build(),
      journalRecord(jobId, sourceRecordId).updated(HOLDINGS).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].relatedHoldingsInfo[0].actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return marc bib and all entities without errors record processing log DTO collection")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithoutErrorsRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    String instanceId = UUID.randomUUID().toString();
    final String instanceHrid = "i001";
    String holdingsId = UUID.randomUUID().toString();
    final String holdingsHrid = "h001";
    String itemId = UUID.randomUUID().toString();
    final String itemHrid = "it001";
    String poLineId = UUID.randomUUID().toString();
    final String poLineHrid = "po001";

    saveInstanceHoldingsItemAndPoLine(jobId, sourceRecordId, recordTitle, instanceId, holdingsId, itemId, poLineId);

    // when
    var entries = getEntries(jobId, 1);

    // then
    assertEntry(entries, jobId, sourceRecordId, recordTitle);
    assertFirstOrderWithoutError(entries);
    assertInstanceInfo(entries, instanceId, instanceHrid);
    assertHoldingsInfo(entries, holdingsId, holdingsHrid);
    assertItemInfo(entries, itemId, itemHrid);
    entries
      .body("entries[0].relatedPoLineInfo.idList[0]", is(poLineId))
      .body("entries[0].relatedPoLineInfo.hridList[0]", is(poLineHrid))
      .body("entries[0].relatedPoLineInfo.error", emptyOrNullString());
    assertNoInvoiceInfo(entries);
  }

  @DisplayName("should return discarded for holdings when no holdings created record processing log DTO collection")
  @Test
  void shouldReturnDiscardedForHoldings_whenNoHoldingsCreatedRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    String instanceId = UUID.randomUUID().toString();
    final String instanceHrid = "i001";

    String testError = "testError";

    save(
      journalRecord(jobId, sourceRecordId).created(MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).entity(instanceId, instanceHrid).build(),
      journalRecord(jobId, sourceRecordId).created(HOLDINGS).title(recordTitle).failed(testError).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].error", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.idList[0]", is(instanceId))
      .body("entries[0].relatedInstanceInfo.hridList[0]", is(instanceHrid))
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].id", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].hrid", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].error", is(testError));
  }

  @DisplayName("should return discarded for items when no items created record processing log DTO collection")
  @Test
  void shouldReturnDiscardedForItems_whenNoItemsCreatedRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    String instanceId = UUID.randomUUID().toString();
    final String instanceHrid = "i001";

    String holdingsId = UUID.randomUUID().toString();
    final String holdingsHrid = "h001";

    String testError = "testError";

    save(
      journalRecord(jobId, sourceRecordId).created(MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).entity(instanceId, instanceHrid).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId, holdingsHrid).title(recordTitle).instanceId(instanceId).build(),
      journalRecord(jobId, sourceRecordId).created(ITEM).title(recordTitle).failed(testError).build());

    // when
    var entries = getEntries(jobId, 1);

    // then
    assertEntry(entries, jobId, sourceRecordId, recordTitle);
    assertFirstOrderWithoutError(entries);
    assertInstanceInfo(entries, instanceId, instanceHrid);
    assertHoldingsInfo(entries, holdingsId, holdingsHrid);
    entries
      .body("entries[0].relatedItemInfo[0].id", emptyOrNullString())
      .body("entries[0].relatedItemInfo[0].hrid", emptyOrNullString())
      .body("entries[0].relatedItemInfo[0].error", is(testError));
  }

  @DisplayName("should return marc bib and all entities with multiple items and holdings")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithMultipleItemsAndHoldings() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String instanceId = UUID.randomUUID().toString();

    saveTwoHoldingsWithTwoItemsAndFailedItem(jobId, sourceRecordId, "test title", instanceId, "test error");

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is("test title"));
  }

  @DisplayName(
    "should return marc bib and all entities with items holdings without discarded record processing log DTO collecti"
    + "on")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithItemsHoldingsWithoutDiscardedRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    String instanceId = UUID.randomUUID().toString();
    final String instanceHrid = "i001";
    String holdingsId = UUID.randomUUID().toString();
    final String holdingsHrid = "h001";
    String itemId = UUID.randomUUID().toString();
    final String itemHrid = "it001";
    String permanentLocation = UUID.randomUUID().toString();

    saveNonMatchesFollowedByHoldingsAndItem(jobId, sourceRecordId, recordTitle, instanceId, holdingsId, itemId,
      permanentLocation);

    // when
    var entries = getEntries(jobId, 1);

    // then
    assertEntry(entries, jobId, sourceRecordId, recordTitle);
    assertFirstOrderWithoutError(entries);
    assertInstanceInfo(entries, instanceId, instanceHrid);
    entries.body("entries[0].relatedHoldingsInfo.size()", is(1))
      .body("entries[0].relatedHoldingsInfo[0].permanentLocationId", is(permanentLocation));
    assertHoldingsInfo(entries, holdingsId, holdingsHrid);
    entries.body("entries[0].relatedItemInfo.size()", is(1))
      .body("entries[0].relatedItemInfo[0].holdingsId", is(holdingsId));
    assertItemInfo(entries, itemId, itemHrid);
    assertNoInvoiceInfo(entries);
  }

  @DisplayName(
    "should return marc bib and all entities with discarded items holdings record processing log DTO collection")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithDiscardedItemsHoldingsRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, HOLDINGS).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, INSTANCE).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, ITEM).title(recordTitle).build());

    // when
    var entries = getEntries(jobId, 1);

    // then
    assertEntry(entries, jobId, sourceRecordId, recordTitle);
    assertFirstOrderWithoutError(entries);
    entries
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString());
    assertSingleDiscardedHoldingsAndItem(entries);
    assertNoInvoiceInfo(entries);
  }

  @DisplayName("should not return discarded for marc bib and instance when holdings created on match by instance")
  @Test
  void shouldNotReturnDiscardedForMarcBibAndInstance_whenHoldingsCreatedOnMatchByInstance() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String holdingsEntityId = UUID.randomUUID().toString();
    String holdingsHrId = "holdingsHrid";

    save(
      journalRecord(jobId, sourceRecordId).action(MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, INSTANCE).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsEntityId, holdingsHrId).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].error", emptyOrNullString())
      .body("entries[0].sourceRecordActionStatus", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.actionStatus", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo.size()", is(1))
      .body("entries[0].relatedHoldingsInfo[0].id", is(holdingsEntityId))
      .body("entries[0].relatedHoldingsInfo[0].hrid", is(holdingsHrId))
      .body("entries[0].relatedHoldingsInfo[0].actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should not return discarded for holdings when item created on match by holdings")
  @Test
  void shouldNotReturnDiscardedForHoldings_whenItemCreatedOnMatchByHoldings() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    String itemEntityId = UUID.randomUUID().toString();
    String itemHrId = "itemHrid";

    save(
      journalRecord(jobId, sourceRecordId).action(MATCH, HOLDINGS).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(ITEM).entity(itemEntityId, itemHrId).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].error", emptyOrNullString())
      .body("entries[0].sourceRecordActionStatus", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.actionStatus", emptyOrNullString())
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo.size()", is(0))
      .body("entries[0].relatedItemInfo.size()", is(1))
      .body("entries[0].relatedItemInfo[0].id", is(itemEntityId))
      .body("entries[0].relatedItemInfo[0].hrid", is(itemHrId))
      .body("entries[0].relatedItemInfo[0].actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return marc bib and all entities with multiple items update record processing log DTO collecti"
               + "on")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithMultipleItemsUpdateRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String instanceId = UUID.randomUUID().toString();
    final String instanceHrid = "i001";
    String[] holdingsId = {"9f6b706f-eb88-4d36-92a7-50b03020e881", "e733fc11-c457-4ed7-9ef0-9ea669236a9a"};
    String[] itemId = randomUuids(2);
    String[] itemHrid = {"it001", "it002"};

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(instanceId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).entity(instanceId, instanceHrid).build(),
      journalRecord(jobId, sourceRecordId)
        .updated(ITEM).entity(itemId[0], itemHrid[0]).instanceId(instanceId).holdingsId(holdingsId[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .updated(ITEM).entity(itemId[1], itemHrid[1]).instanceId(instanceId).holdingsId(holdingsId[1]).build());

    // when
    var entries = getEntries(jobId, 1);

    // then
    assertEntry(entries, jobId, sourceRecordId, recordTitle);
    assertFirstOrderWithoutError(entries);
    assertInstanceInfo(entries, instanceId, instanceHrid);
    assertBothHoldingsAndItems(entries, holdingsId, itemId, itemHrid);
    assertNoInvoiceInfo(entries);
  }

  private void saveInstanceWithOneCreatedAndTwoFailedHoldings(String jobId, String sourceRecordId, String recordTitle,
                                                              String marcBibEntityId, String instanceId,
                                                              String[] holdingsId, String errorMsg1, String errorMsg2) {
    final String instanceHrid = "i001";
    String[] holdingsHrid = {"h001", "h002", "h003"};
    String permanentLocation = UUID.randomUUID().toString();
    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INSTANCE).entity(instanceId, instanceHrid).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId[0], holdingsHrid[0]).title(recordTitle).instanceId(instanceId)
        .permanentLocationId(permanentLocation).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId[1], null).title(recordTitle).failed(errorMsg1).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId[2], null).title(recordTitle).failed(errorMsg2).build());
  }

  private static void assertEachHoldingsIsOneOf(ValidatableResponse entries, String[] holdingsIds,
                                                Matcher<Object> expectedActionStatus,
                                                Matcher<Object> expectedErrorMessage) {
    IntStream.range(0, holdingsIds.length).forEach(index -> entries
      .body("entries[0].relatedHoldingsInfo[%d].id".formatted(index), oneOf(holdingsIds))
      .body("entries[0].relatedHoldingsInfo[%d].actionStatus".formatted(index), expectedActionStatus)
      .body("entries[0].relatedHoldingsInfo[%d].error".formatted(index), expectedErrorMessage));
  }

  private void saveInstanceHoldingsItemAndPoLine(String jobId, String sourceRecordId, String recordTitle,
                                                 String instanceId, String holdingsId, String itemId, String poLineId) {
    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(instanceId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).entity(instanceId, "i001").build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId, "h001").instanceId(instanceId).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemId, "it001").instanceId(instanceId).holdingsId(holdingsId).build(),
      journalRecord(jobId, sourceRecordId)
        .created(PO_LINE).entity(poLineId, "po001").instanceId(instanceId).build());
  }

  private void saveTwoHoldingsWithTwoItemsAndFailedItem(String jobId, String sourceRecordId, String recordTitle,
                                                        String instanceId, String errorMsg) {
    String[] holdingsId = randomUuids(2);
    String[] holdingsHrid = {"h001", "h002"};
    String[] itemId = randomUuids(2);
    String[] itemHrid = {"it001", "it002"};
    String[] permanentLocation = randomUuids(2);
    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(instanceId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(INSTANCE).entity(instanceId, "i001").build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId[0], holdingsHrid[0]).instanceId(instanceId)
        .permanentLocationId(permanentLocation[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId[1], holdingsHrid[1]).instanceId(instanceId)
        .permanentLocationId(permanentLocation[1]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemId[0], itemHrid[0]).instanceId(instanceId).holdingsId(holdingsId[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemId[1], itemHrid[1]).instanceId(instanceId).holdingsId(holdingsId[1]).build(),
      journalRecord(jobId, sourceRecordId).created(ITEM).failed(errorMsg).build());
  }

  private void saveNonMatchesFollowedByHoldingsAndItem(String jobId, String sourceRecordId, String recordTitle,
                                                       String instanceId, String holdingsId, String itemId,
                                                       String permanentLocation) {
    save(
      journalRecord(jobId, sourceRecordId).created(MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INSTANCE).entity(instanceId, "i001").title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, HOLDINGS).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, ITEM).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsId, "h001").title(recordTitle).instanceId(instanceId)
        .permanentLocationId(permanentLocation).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemId, "it001").title(recordTitle).instanceId(instanceId).holdingsId(holdingsId)
        .build());
  }

  private static void assertSingleDiscardedHoldingsAndItem(ValidatableResponse entries) {
    entries
      .body("entries[0].relatedHoldingsInfo.size()", is(1))
      .body("entries[0].relatedHoldingsInfo[0].id", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].hrid", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].permanentLocationId", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].error", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedItemInfo.size()", is(1))
      .body("entries[0].relatedItemInfo[0].id", emptyOrNullString())
      .body("entries[0].relatedItemInfo[0].hrid", emptyOrNullString())
      .body("entries[0].relatedItemInfo[0].holdingsId", emptyOrNullString())
      .body("entries[0].relatedItemInfo[0].error", emptyOrNullString())
      .body("entries[0].relatedItemInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  private static void assertBothHoldingsAndItems(ValidatableResponse entries, String[] holdingsIds, String[] itemIds,
                                                 String[] itemHrids) {
    entries
      .body("entries[0].relatedHoldingsInfo.size()", is(2))
      .body("entries[0].relatedHoldingsInfo[0].id", in(holdingsIds))
      .body("entries[0].relatedHoldingsInfo[1].id", in(holdingsIds))
      .body("entries[0].relatedItemInfo[0].id", in(itemIds))
      .body("entries[0].relatedItemInfo[0].hrid", in(itemHrids))
      .body("entries[0].relatedItemInfo[0].error", emptyOrNullString())
      .body("entries[0].relatedItemInfo[1].id", in(itemIds))
      .body("entries[0].relatedItemInfo[1].hrid", in(itemHrids))
      .body("entries[0].relatedItemInfo[1].error", emptyOrNullString());
  }
}
