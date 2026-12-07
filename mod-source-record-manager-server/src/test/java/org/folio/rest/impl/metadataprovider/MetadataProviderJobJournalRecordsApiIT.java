package org.folio.rest.impl.metadataprovider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import io.restassured.response.ValidatableResponse;
import java.util.List;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.dao.IncomingRecordDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.IncomingRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.JournalRecordCollection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of the journal records and incoming records of jobs.
 */
class MetadataProviderJobJournalRecordsApiIT extends MetadataProviderJobApiBase {

  private static final String GET_INCOMING_RECORDS_BY_ID = "/metadata-provider/incomingRecords/";
  private static final String SORT_BY_ORDER_DESC = "?sortBy=source_record_order&order=desc";

  @DisplayName("should return empty list when processing was not started")
  @Test
  void shouldReturnEmptyList_whenProcessingWasNotStarted() {
    // given
    var jobExecutionId = postSingleJob().getId();

    // when
    var journalRecords = getJournalRecords(jobExecutionId)
      .statusCode(HttpStatus.SC_OK)
      .extract().as(JournalRecordCollection.class);

    // then
    assertThat(journalRecords.getTotalRecords()).isZero();
    assertThat(journalRecords.getJournalRecords()).isEmpty();
  }

  @DisplayName("should return not found when job execution does not exist")
  @Test
  void shouldReturnNotFound_whenJobExecutionDoesNotExist() {
    // when
    var response = getJournalRecords(UUID.randomUUID().toString());

    // then
    response
      .statusCode(HttpStatus.SC_NOT_FOUND)
      .body(notNullValue(String.class));
  }

  @DisplayName("should return bad request when parameter sort by is invalid")
  @Test
  void shouldReturnBadRequest_whenParameterSortByIsInvalid() {
    // given
    var jobExecutionId = postSingleJob().getId();

    // when
    var response = getJournalRecords(jobExecutionId + "?sortBy=foo&order=asc");

    // then
    response
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .body(notNullValue(String.class));
  }

  @DisplayName("should return journal records sorted by source record order")
  @Test
  void shouldReturnJournalRecordsSortedBySourceRecordOrder() {
    // given
    var jobExecutionId = postSingleJob().getId();
    saveTwoCreatedRecords(jobExecutionId, "test title");

    // when
    var journalRecords = getJournalRecords(jobExecutionId + SORT_BY_ORDER_DESC)
      .statusCode(HttpStatus.SC_OK)
      .extract().as(JournalRecordCollection.class);

    // then
    assertThat(journalRecords.getTotalRecords()).isEqualTo(4);
    assertThat(journalRecords.getJournalRecords()).hasSize(4);
    var orders = journalRecords.getJournalRecords().stream().map(JournalRecord::getSourceRecordOrder).toList();
    assertThat(orders.get(1)).isEqualTo(orders.get(0));
    assertThat(orders.get(1)).isGreaterThan(orders.get(2));
    assertThat(orders.get(3)).isEqualTo(orders.get(2));
  }

  @DisplayName("should return journal records with title when sorted by source record order2")
  @Test
  void shouldReturnJournalRecordsWithTitle_whenSortedBySourceRecordOrder2() {
    // given
    var jobExecutionId = postSingleJob().getId();
    var expectedTitle = "The Journal of ecclesiastical history.";
    saveTwoCreatedRecords(jobExecutionId, expectedTitle);

    // when
    var journalRecords = getJournalRecords(jobExecutionId + SORT_BY_ORDER_DESC)
      .statusCode(HttpStatus.SC_OK)
      .body("journalRecords.size()", is(4))
      .extract().as(JournalRecordCollection.class);

    // then
    assertThat(journalRecords.getJournalRecords())
      .filteredOn(record -> record.getEntityType() == MARC_BIBLIOGRAPHIC)
      .isNotEmpty()
      .allSatisfy(record -> assertThat(record.getTitle()).isEqualTo(expectedTitle));
  }

  @DisplayName("should return empty list when logs are marked for deletion")
  @Test
  void shouldReturnEmptyList_whenLogsAreMarkedForDeletion() {
    // given
    var jobExecutionId = postSingleJob().getId();
    var deleteResponse = returnDeletedJobExecutionResponse(new String[] {jobExecutionId});
    assertThat(deleteResponse.getJobExecutionDetails().getFirst().getJobExecutionId()).isEqualTo(jobExecutionId);
    assertThat(deleteResponse.getJobExecutionDetails().getFirst().getIsDeleted()).isTrue();

    // when
    var response = getJournalRecords(jobExecutionId);

    // then
    response.statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return not found incoming record by id")
  @Test
  void shouldReturnNotFoundIncomingRecordById() {
    // when & then
    given()
      .when()
      .get(GET_INCOMING_RECORDS_BY_ID + UUID.randomUUID())
      .then()
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return incoming record by id")
  @Test
  void shouldReturnIncomingRecordById() {
    // given
    var jobExecutionId = postJobId();
    var id = UUID.randomUUID().toString();
    var incomingRecord = new IncomingRecord()
      .withId(id)
      .withJobExecutionId(jobExecutionId)
      .withRecordType(IncomingRecord.RecordType.MARC_BIB)
      .withOrder(0)
      .withRawRecordContent("rawRecord")
      .withParsedRecordContent("parsedRecord");
    await(new IncomingRecordDaoImpl(new PostgresClientFactory(vertx)).saveBatch(List.of(incomingRecord), TENANT_ID));

    // when
    var response = given()
      .when()
      .get(GET_INCOMING_RECORDS_BY_ID + id)
      .then();

    // then
    response
      .statusCode(HttpStatus.SC_OK)
      .body("id", is(id))
      .body("jobExecutionId", is(jobExecutionId));
  }

  private JobExecution postSingleJob() {
    var jobExecutions = constructAndPostInitJobExecutionRqDto(1).getJobExecutions();
    assertThat(jobExecutions).hasSize(1);
    return jobExecutions.getFirst();
  }

  /**
   * Saves a MARC bibliographic and an instance record for each of the source record orders 1 and 2.
   */
  private void saveTwoCreatedRecords(String jobExecutionId, String title) {
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title(title).order(1).build(),
      journalRecord(jobExecutionId, sourceId).created(INSTANCE).title(title).order(1).build(),
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title(title).order(2).build(),
      journalRecord(jobExecutionId, sourceId).created(INSTANCE).title(title).order(2).build());
  }

  private ValidatableResponse getJournalRecords(String pathSuffix) {
    return given()
      .when()
      .get(GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH + pathSuffix)
      .then();
  }
}
