package org.folio.rest.impl.metadataprovider;

import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.rest.jaxrs.model.JobExecution.SubordinationType.CHILD;
import static org.folio.support.JournalRecordBuilder.saveInOrder;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

import io.restassured.builder.ResponseSpecBuilder;
import io.restassured.response.ValidatableResponse;
import io.restassured.specification.ResponseSpecification;
import io.vertx.core.json.JsonObject;
import java.util.List;
import java.util.stream.Stream;
import org.folio.HttpStatus;
import org.folio.dao.JournalRecordDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.DeleteJobExecutionsReq;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;

/**
 * Common fixtures of the tests of the job execution endpoints of MetadataProvider.
 */
abstract class MetadataProviderJobApiBase extends AbstractIntegrationTest {

  protected static final String GET_JOB_EXECUTIONS_PATH = "/metadata-provider/jobExecutions";
  protected static final String GET_JOB_EXECUTION_JOURNAL_RECORDS_PATH = "/metadata-provider/journalRecords/";
  private static final String GET_JOB_EXECUTION_SUMMARY_PATH = "/metadata-provider/jobSummary/";

  private JournalRecordDaoImpl journalRecordDao;

  protected static List<JobExecution> childrenOf(List<JobExecution> jobExecutions) {
    return jobExecutions.stream()
      .filter(jobExecution -> jobExecution.getSubordinationType().equals(CHILD))
      .toList();
  }

  protected List<JobExecution> postChildJobs(int filesNumber) {
    return childrenOf(constructAndPostInitJobExecutionRqDto(filesNumber).getJobExecutions());
  }

  protected String postJobId() {
    return constructAndPostInitJobExecutionRqDto(1).getJobExecutions().getFirst().getId();
  }

  protected void putJobExecution(JobExecution jobExecution) {
    given()
      .body(JsonObject.mapFrom(jobExecution).encode())
      .when()
      .put(JOB_EXECUTION_PATH + jobExecution.getId())
      .then()
      .statusCode(HttpStatus.SC_OK);
  }

  protected void markAsDeleted(List<String> jobExecutionIds) {
    given()
      .body(new DeleteJobExecutionsReq().withIds(jobExecutionIds))
      .delete(JOB_EXECUTION_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("jobExecutionDetails*.isDeleted", everyItem(is(true)));
  }

  protected void saveJournalRecords(JournalRecord... records) {
    await(saveInOrder(journalRecordDao, TENANT_ID, records));
  }

  protected ValidatableResponse getSummary(String jobExecutionId) {
    return given()
      .when()
      .get(GET_JOB_EXECUTION_SUMMARY_PATH + jobExecutionId)
      .then()
      .statusCode(HttpStatus.SC_OK);
  }

  protected static ResponseSpecification counts(String summary, int created, int updated, int discarded, int errors) {
    return new ResponseSpecBuilder()
      .expectBody(summary + ".totalCreatedEntities", is(created))
      .expectBody(summary + ".totalUpdatedEntities", is(updated))
      .expectBody(summary + ".totalDiscardedEntities", is(discarded))
      .expectBody(summary + ".totalErrors", is(errors))
      .build();
  }

  protected static ResponseSpecification noCounts(String summary) {
    return new ResponseSpecBuilder()
      .expectBody(summary + ".totalCreatedEntities", emptyOrNullString())
      .expectBody(summary + ".totalUpdatedEntities", emptyOrNullString())
      .expectBody(summary + ".totalDiscardedEntities", emptyOrNullString())
      .expectBody(summary + ".totalErrors", emptyOrNullString())
      .build();
  }

  protected static ResponseSpecification absent(String... summaries) {
    var builder = new ResponseSpecBuilder();
    Stream.of(summaries).forEach(summary -> builder.expectBody(summary, nullValue()));
    return builder.build();
  }

  @BeforeEach
  void setUpJournalRecordDao() {
    journalRecordDao = new JournalRecordDaoImpl(new PostgresClientFactory(vertx));
  }
}
