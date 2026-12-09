package org.folio.rest.impl.metadataprovider;

import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.support.JournalRecordBuilder.saveInOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

import io.restassured.response.ValidatableResponse;
import io.restassured.specification.RequestSpecification;
import io.vertx.core.Future;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.HttpStatus;
import org.folio.dao.JournalRecordDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;

/**
 * Common fixtures of the job log entries API tests.
 */
abstract class MetadataProviderRecordProcessingLogTestBase extends AbstractIntegrationTest {

  protected static final String GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH = "/metadata-provider/jobLogEntries";

  private JournalRecordDaoImpl journalRecordDao;

  protected String createJobExecutionId() {
    return constructAndPostInitJobExecutionRqDto(1).getJobExecutions().getFirst().getId();
  }

  /**
   * Saves the records in the given order and waits until they are stored.
   */
  protected void save(JournalRecord... records) {
    await(saveAsync(records));
  }

  protected Future<Void> saveAsync(JournalRecord... records) {
    return saveInOrder(journalRecordDao, TENANT_ID, records);
  }

  /**
   * Gets the log entries of the job and checks that the response holds {@code count} of them in total.
   */
  protected ValidatableResponse getEntries(String jobId, int count) {
    return getEntries(given(), jobId, count);
  }

  protected ValidatableResponse getEntries(RequestSpecification request, String jobId, int count) {
    return request
      .when()
      .get(GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH + "/" + jobId)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("entries", hasSize(count))
      .body("totalRecords", is(count));
  }

  protected static String[] randomUuids(int n) {
    return Stream.generate(() -> UUID.randomUUID().toString()).limit(n).toArray(String[]::new);
  }

  protected static void assertEntry(ValidatableResponse entries, String jobId, String sourceRecordId, String title) {
    entries
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(title));
  }

  protected static void assertFirstOrderWithoutError(ValidatableResponse entries) {
    entries
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].error", emptyOrNullString());
  }

  protected static void assertInstanceInfo(ValidatableResponse entries, String instanceId, String instanceHrid) {
    entries
      .body("entries[0].relatedInstanceInfo.idList[0]", is(instanceId))
      .body("entries[0].relatedInstanceInfo.hridList[0]", is(instanceHrid))
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString());
  }

  protected static void assertHoldingsInfo(ValidatableResponse entries, String holdingsId, String holdingsHrid) {
    entries
      .body("entries[0].relatedHoldingsInfo[0].id", is(holdingsId))
      .body("entries[0].relatedHoldingsInfo[0].hrid", is(holdingsHrid))
      .body("entries[0].relatedHoldingsInfo[0].error", emptyOrNullString());
  }

  protected static void assertItemInfo(ValidatableResponse entries, String itemId, String itemHrid) {
    entries
      .body("entries[0].relatedItemInfo[0].id", is(itemId))
      .body("entries[0].relatedItemInfo[0].hrid", is(itemHrid))
      .body("entries[0].relatedItemInfo[0].error", emptyOrNullString());
  }

  protected static void assertNoInvoiceInfo(ValidatableResponse entries) {
    entries
      .body("entries[0].relatedInvoiceInfo.idList", empty())
      .body("entries[0].relatedInvoiceInfo.hridList", empty())
      .body("entries[0].relatedInvoiceInfo.error", emptyOrNullString());
  }

  @BeforeEach
  void setUp() {
    journalRecordDao = new JournalRecordDaoImpl(new PostgresClientFactory(vertx));
  }
}
