package org.folio.rest.impl.metadataprovider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_HOLDINGS;
import static org.folio.rest.jaxrs.model.MetadataProviderJobLogEntriesJobExecutionIdGetOrder.ASC;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;

import java.util.List;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.RecordProcessingLogDto;
import org.folio.rest.jaxrs.model.RecordProcessingLogDtoCollection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Sorting, paging and filtering of job log entries.
 */
class MetadataProviderRecordProcessingLogQueryIT extends MetadataProviderRecordProcessingLogTestBase {

  private static final String SORT_BY_PARAM = "sortBy";
  private static final String SORT_ORDER_PARAM = "order";

  @DisplayName("should return empty list on get when has no log records by specified job id")
  @Test
  void shouldReturnEmptyListOnGet_whenHasNoLogRecordsBySpecifiedJobId() {
    // when & then
    given()
      .when()
      .get(GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH + "/" + UUID.randomUUID())
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("entries", empty())
      .body("totalRecords", is(0));
  }

  @DisplayName("should return sorted entries when sort by parameter specified")
  @Test
  void shouldReturnSortedEntries_whenSortByParameterSpecified() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId1 = UUID.randomUUID().toString();
    String sourceRecordId2 = UUID.randomUUID().toString();
    String sourceRecordId3 = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId1).created(MARC_BIBLIOGRAPHIC).order(1).build(),
      journalRecord(jobId, sourceRecordId1).created(INSTANCE).entity(null, "in00000000002").order(1).build(),
      journalRecord(jobId, sourceRecordId2).created(MARC_BIBLIOGRAPHIC).build(),
      journalRecord(jobId, sourceRecordId2).created(INSTANCE).entity(null, "in00000000001").build(),
      journalRecord(jobId, sourceRecordId3).created(MARC_BIBLIOGRAPHIC).order(3).build(),
      journalRecord(jobId, sourceRecordId3).created(INSTANCE).entity(null, "in00000000003").order(3).build());

    // when & then
    List<RecordProcessingLogDto> recordProcessingLogDtos = getEntries(given()
      .queryParam("sortBy", "source_record_order")
      .queryParam("order", "desc"), jobId, 3)
      .extract().body().as(RecordProcessingLogDtoCollection.class).getEntries();

    assertThat(Integer.parseInt(recordProcessingLogDtos.get(0).getSourceRecordOrder()) > Integer.parseInt(
      recordProcessingLogDtos.get(1).getSourceRecordOrder())).isTrue();
    assertThat(Integer.parseInt(recordProcessingLogDtos.get(1).getSourceRecordOrder()) > Integer.parseInt(
      recordProcessingLogDtos.get(2).getSourceRecordOrder())).isTrue();
  }

  @DisplayName("should return bad request on get when invalid sorting field is specified")
  @Test
  void shouldReturnBadRequestOnGet_whenInvalidSortingFieldIsSpecified() {
    // when & then
    given()
      .queryParam("sortBy", "invalid_field")
      .queryParam("order", "asc")
      .when()
      .get(GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH + "/" + UUID.randomUUID())
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should return limited collection on get with limit and offset")
  @Test
  void shouldReturnLimitedCollectionOnGetWithLimitAndOffset() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId1 = UUID.randomUUID().toString();
    String recordTitle1 = "title1";
    String marcBibEntityId1 = UUID.randomUUID().toString();

    saveThreeInstances(jobId, sourceRecordId1, marcBibEntityId1, recordTitle1);

    // when & then
    given()
      .queryParam("sortBy", "source_record_order")
      .queryParam("order", "desc")
      .queryParam("limit", "1")
      .queryParam("offset", "1")
      .when()
      .get(GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH + "/" + jobId)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("entries.size()", is(1))
      .body("totalRecords", is(3))
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId1))
      .body("entries[0].incomingRecordId", is(sourceRecordId1))
      .body("entries[0].sourceRecordTitle", is(recordTitle1))
      .body("entries[0].sourceRecordOrder", is("1"))
      .body("entries[0].relatedHoldingsInfo.hrid", is(empty()))
      .body("entries[0].sourceRecordType", is(MARC_BIBLIOGRAPHIC.value()));
  }

  @DisplayName("should not return marc bib records when instance discarder retrieving with errors only param")
  @Test
  void shouldNotReturnMarcBibRecords_whenInstanceDiscarderRetrievingWithErrorsOnlyParam() {
    // given
    var jobId = createJobExecutionId();

    saveTwoFailedInstances(jobId);

    // when & then
    getEntries(given().param("errorsOnly", true), jobId, 2)
      .body("entries[0].relatedInstanceInfo.error", is("Error description 1"))
      .body("entries[1].relatedInstanceInfo.error", is("Error description 2"))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[1].sourceRecordOrder", is("3"));

    given()
      .param("errorsOnly", true)
      .param("entityType", "MARC")
      .when()
      .get(GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH + "/" + jobId)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("entries", is(empty()))
      .body("totalRecords", is(0));
  }

  @DisplayName("should return only one summary entity when retrieve using entity type param with value holdings")
  @Test
  void shouldReturnOnlyOneSummaryEntity_whenRetrieveUsingEntityTypeParamWithValueHoldings() {
    // given
    var jobId = createJobExecutionId();

    String sourceRecordId1 = UUID.randomUUID().toString();
    String sourceRecordId2 = UUID.randomUUID().toString();
    String sourceRecordId3 = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId1).created(MARC_BIBLIOGRAPHIC).order(1).build(),
      journalRecord(jobId, sourceRecordId1).created(INSTANCE).entity(null, "in00000000002").order(1).build(),
      journalRecord(jobId, sourceRecordId1).created(HOLDINGS).entity(null, "ho00000000002").order(1).build(),
      journalRecord(jobId, sourceRecordId2).created(MARC_BIBLIOGRAPHIC).build(),
      journalRecord(jobId, sourceRecordId2).created(INSTANCE).entity(null, "in00000000001").build(),
      journalRecord(jobId, sourceRecordId3).created(MARC_BIBLIOGRAPHIC).order(3).error("").build(),
      journalRecord(jobId, sourceRecordId3).created(INSTANCE).entity(null, "in00000000003").order(3).build());

    // when & then
    getEntries(given().param("entityType", INSTANCE.value()), jobId, 3);

    getEntries(given().param("entityType", HOLDINGS.value()), jobId, 1);
  }

  @DisplayName("should return entries in correct order when source record has multiple holdings and items")
  @Test
  void shouldReturnEntriesInCorrectOrder_whenSourceRecordHasMultipleHoldingsAndItems() {
    // given
    var jobId = createJobExecutionId();
    saveRecordsWithHoldingsAndItemsInTheSecond(jobId);

    // when & then
    getEntries(given()
      .queryParam(SORT_BY_PARAM, "source_record_order")
      .queryParam(SORT_ORDER_PARAM, ASC.name()), jobId, 3)
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[1].sourceRecordOrder", is("1"))
      .body("entries[2].sourceRecordOrder", is("2"));
  }

  @DisplayName("should return all entries when sorting by holdings status with multiple holdings and items")
  @Test
  void shouldReturnAllEntries_whenSortingByHoldingsStatusWithMultipleHoldingsAndItems() {
    // Regression test: when a source record has multiple holdings AND multiple items, sorting by
    // holdings_action_status used to apply LIMIT to the cartesian-product rows (holdings × items)
    // instead of to source records, causing other records to be silently dropped.

    // given
    var jobId = createJobExecutionId();
    saveRecordsWithTwoHoldingsAndTwoItems(jobId);

    // limit=3 equals the number of source records; with the old bug, LIMIT operated on cartesian-
    // product rows so S2 and S3 would be missing from the response.

    // when & then
    getEntries(given()
      .queryParam(SORT_BY_PARAM, "holdings_action_status")
      .queryParam(SORT_ORDER_PARAM, ASC.name())
      .queryParam("limit", "3"), jobId, 3)
      .body("entries[0].relatedHoldingsInfo.size()", is(2))
      .body("entries[0].relatedItemInfo.size()", is(2));
  }

  @DisplayName("should return all entries when sorting by item status with multiple holdings and items")
  @Test
  void shouldReturnAllEntries_whenSortingByItemStatusWithMultipleHoldingsAndItems() {
    // Regression test: same cartesian-product pagination bug as above but triggered via item_action_status sort.

    // given
    var jobId = createJobExecutionId();
    saveRecordsWithTwoHoldingsAndTwoItems(jobId);

    // when & then
    getEntries(given()
      .queryParam(SORT_BY_PARAM, "item_action_status")
      .queryParam(SORT_ORDER_PARAM, ASC.name())
      .queryParam("limit", "3"), jobId, 3)
      .body("entries[0].relatedHoldingsInfo.size()", is(2))
      .body("entries[0].relatedItemInfo.size()", is(2));
  }

  @DisplayName("should return marc holdings records and keep the order sequence")
  @Test
  void shouldReturnMarcHoldingsRecordsAndKeepTheOrderSequence() {
    // given
    var jobId = createJobExecutionId();
    saveOneCreatedAndTwoFailedMarcHoldings(jobId);

    // when & then
    getEntries(jobId, 3)
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[1].sourceRecordOrder", is("1"))
      .body("entries[2].sourceRecordOrder", is("2"));
  }

  private void saveRecordsWithTwoHoldingsAndTwoItems(String jobId) {
    String[] sourceRecordIds = randomUuids(3);
    String[] instanceIds = randomUuids(3);
    // S1 (order=0): 2 holdings x 2 items = 4 cartesian-product rows in old SQL
    saveInstanceOnly(jobId, sourceRecordIds[0], instanceIds[0], 0);
    saveHoldingsAndItemsOfTheFirst(jobId, sourceRecordIds[0], instanceIds[0]);
    // S2 and S3 have no holdings and items
    saveInstanceOnly(jobId, sourceRecordIds[1], instanceIds[1], 1);
    saveInstanceOnly(jobId, sourceRecordIds[2], instanceIds[2], 2);
  }

  private void saveThreeInstances(String jobId, String sourceRecordId1, String marcBibEntityId1, String recordTitle1) {
    String sourceRecordId2 = UUID.randomUUID().toString();
    String sourceRecordId3 = UUID.randomUUID().toString();
    String marcBibEntityId2 = UUID.randomUUID().toString();
    String marcBibEntityId3 = UUID.randomUUID().toString();
    save(
      journalRecord(jobId, sourceRecordId1)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId1, null).title(recordTitle1).order(1).build(),
      journalRecord(jobId, sourceRecordId1).created(INSTANCE).entity(null, "in00000000001").order(1).build(),
      journalRecord(jobId, sourceRecordId2)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId2, null).title("title0").build(),
      journalRecord(jobId, sourceRecordId2).created(INSTANCE).build(),
      journalRecord(jobId, sourceRecordId3)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId3, null).title("title3").order(3).build(),
      journalRecord(jobId, sourceRecordId3).created(INSTANCE).order(3).build());
  }

  private void saveTwoFailedInstances(String jobId) {
    String sourceRecordId1 = UUID.randomUUID().toString();
    String sourceRecordId2 = UUID.randomUUID().toString();
    save(
      journalRecord(jobId, sourceRecordId1).created(MARC_BIBLIOGRAPHIC).build(),
      journalRecord(jobId, sourceRecordId1)
        .created(INSTANCE).entity(null, "in00000000001").failed("Error description 1").build(),
      journalRecord(jobId, sourceRecordId2).created(MARC_BIBLIOGRAPHIC).order(3).build(),
      journalRecord(jobId, sourceRecordId2)
        .created(INSTANCE).entity(null, "in00000000003").order(3).failed("Error description 2").build());
  }

  private void saveRecordsWithHoldingsAndItemsInTheSecond(String jobId) {
    String[] sourceRecordIds = randomUuids(3);
    String[] instanceIds = randomUuids(3);
    saveParsedInstance(jobId, sourceRecordIds[0], instanceIds[0], 0);
    saveParsedInstance(jobId, sourceRecordIds[1], instanceIds[1], 1);
    saveTwoHoldingsAndItems(jobId, sourceRecordIds[1], instanceIds[1]);
    saveParsedInstance(jobId, sourceRecordIds[2], instanceIds[2], 2);
  }

  private void saveParsedInstance(String jobId, String sourceRecordId, String instanceId, int order) {
    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).order(order).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(instanceId, null).title("test title").order(order).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INSTANCE).entity(instanceId, "i00" + (order + 1)).order(order).build());
  }

  private void saveTwoHoldingsAndItems(String jobId, String sourceRecordId, String instanceId) {
    String[] holdingsIds = randomUuids(2);
    String[] itemIds = randomUuids(2);
    save(
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsIds[0], "ho001").order(1).instanceId(instanceId)
        .holdingsId(holdingsIds[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsIds[1], "ho002").order(1).instanceId(instanceId)
        .holdingsId(holdingsIds[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemIds[0], "it001").order(1).instanceId(instanceId).holdingsId(holdingsIds[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemIds[1], "it002").order(1).instanceId(instanceId).holdingsId(holdingsIds[1]).build());
  }

  private void saveOneCreatedAndTwoFailedMarcHoldings(String jobId) {
    String errMessage =
      "{\"error\":\"A new MARC-Holding was not created because the incoming record already contained a 999ff$s or 999"
      + "ff$i field\"}";
    saveCreatedMarcHoldings(jobId, UUID.randomUUID().toString());
    saveFailedMarcHoldings(jobId, UUID.randomUUID().toString(), 0, errMessage);
    saveFailedMarcHoldings(jobId, UUID.randomUUID().toString(), 2, errMessage);
  }

  private void saveCreatedMarcHoldings(String jobId, String sourceRecordId) {
    String marcHoldingsEntityId = UUID.randomUUID().toString();
    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).order(1).build(),
      journalRecord(jobId, sourceRecordId).created(MARC_HOLDINGS).entity(marcHoldingsEntityId, null).order(1).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(UUID.randomUUID().toString(), "ho00000000002").title("No Content").order(1)
        .instanceId(UUID.randomUUID().toString()).permanentLocationId(UUID.randomUUID().toString()).build(),
      journalRecord(jobId, sourceRecordId).created(MARC_HOLDINGS).entity(marcHoldingsEntityId, null).order(1).build());
  }

  private void saveFailedMarcHoldings(String jobId, String sourceRecordId, int order, String errorMessage) {
    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).order(order).failed(errorMessage).build(),
      journalRecord(jobId, sourceRecordId).created(MARC_HOLDINGS).order(order).failed(errorMessage).build());
  }

  private void saveHoldingsAndItemsOfTheFirst(String jobId, String sourceRecordId, String instanceId) {
    String[] holdingsIds = randomUuids(2);
    String[] itemIds = randomUuids(2);
    save(
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsIds[0], "ho001").instanceId(instanceId).holdingsId(holdingsIds[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(HOLDINGS).entity(holdingsIds[1], "ho002").instanceId(instanceId).holdingsId(holdingsIds[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemIds[0], "it001").instanceId(instanceId).holdingsId(holdingsIds[0]).build(),
      journalRecord(jobId, sourceRecordId)
        .created(ITEM).entity(itemIds[1], "it002").instanceId(instanceId).holdingsId(holdingsIds[1]).build());
  }

  private void saveInstanceOnly(String jobId, String sourceRecordId, String instanceId, int order) {
    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(instanceId, null).title("title" + order).order(order).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INSTANCE).entity(instanceId, "i00" + (order + 1)).order(order).build());
  }
}
