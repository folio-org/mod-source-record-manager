package org.folio.rest.impl.metadataprovider;

import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.folio.support.JournalRecordBuilder.saveInOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;

import io.restassured.response.ValidatableResponse;
import java.util.Map;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.dao.JournalRecordDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.support.AbstractIntegrationTest;
import org.folio.support.JournalRecordBuilder;
import org.junit.jupiter.api.BeforeEach;

/**
 * Common fixtures of the job log entries API tests: every test gets its own job execution and incoming record id,
 * saves journal records for them and reads the log entries built from those records.
 */
abstract class AbstractJobLogEntriesApi extends AbstractIntegrationTest {

  static final String JOB_LOG_ENTRIES_PATH = "/metadata-provider/jobLogEntries";
  static final String TITLE = "test title";

  String jobId;
  String incomingRecordId;

  private JournalRecordDaoImpl journalRecordDao;

  @BeforeEach
  void setUpJobExecution() {
    journalRecordDao = new JournalRecordDaoImpl(new PostgresClientFactory(vertx));
    jobId = constructAndPostInitJobExecutionRqDto(1).getJobExecutions().getFirst().getId();
    incomingRecordId = randomId();
  }

  static String randomId() {
    return UUID.randomUUID().toString();
  }

  /**
   * Starts a journal record of the incoming record of the test.
   */
  JournalRecordBuilder entry() {
    return journalRecord(jobId, incomingRecordId);
  }

  JournalRecord parsed() {
    return entry().action(PARSE, null).build();
  }

  JournalRecord createdMarcBib() {
    return entry().created(MARC_BIBLIOGRAPHIC).entity(randomId(), null).title(TITLE).build();
  }

  JournalRecord matched(JournalRecord.EntityType entityType) {
    return entry().action(MATCH, entityType).title(TITLE).build();
  }

  JournalRecord nonMatched(JournalRecord.EntityType entityType) {
    return entry().action(NON_MATCH, entityType).title(TITLE).build();
  }

  void save(JournalRecord... records) {
    await(saveInOrder(journalRecordDao, TENANT_ID, records));
  }

  ValidatableResponse getRecordLogEntry(String recordId) {
    return given()
      .when()
      .get(JOB_LOG_ENTRIES_PATH + "/" + jobId + "/records/" + recordId)
      .then()
      .statusCode(HttpStatus.SC_OK);
  }

  /**
   * Gets the log entry of the incoming record of the test and checks that it belongs to it.
   */
  ValidatableResponse getIncomingRecordLogEntry() {
    return getRecordLogEntry(incomingRecordId)
      .body("jobExecutionId", is(jobId))
      .body("incomingRecordId", is(incomingRecordId));
  }

  ValidatableResponse getJobLogEntries(Map<String, ?> queryParams) {
    return given()
      .queryParams(queryParams)
      .when()
      .get(JOB_LOG_ENTRIES_PATH + "/" + jobId)
      .then()
      .statusCode(HttpStatus.SC_OK);
  }

  static ValidatableResponse assertInstance(ValidatableResponse response, String id, String hrid) {
    return response
      .body("relatedInstanceInfo.idList[0]", is(id))
      .body("relatedInstanceInfo.hridList[0]", is(hrid))
      .body("relatedInstanceInfo.error", emptyOrNullString());
  }

  static ValidatableResponse assertHoldings(ValidatableResponse response, int index, String id, String hrid) {
    var path = "relatedHoldingsInfo[" + index + "]";
    return response
      .body(path + ".id", is(id))
      .body(path + ".hrid", is(hrid))
      .body(path + ".error", emptyOrNullString());
  }

  static ValidatableResponse assertItem(ValidatableResponse response, int index, String id, String hrid) {
    var path = "relatedItemInfo[" + index + "]";
    return response
      .body(path + ".id", is(id))
      .body(path + ".hrid", is(hrid))
      .body(path + ".error", emptyOrNullString());
  }

  static ValidatableResponse assertNoInvoice(ValidatableResponse response) {
    return response
      .body("relatedInvoiceInfo.idList", empty())
      .body("relatedInvoiceInfo.hridList", empty())
      .body("relatedInvoiceInfo.error", emptyOrNullString());
  }
}
