package org.folio.rest.impl.changemanager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import io.restassured.response.ValidatableResponse;
import io.vertx.core.json.JsonObject;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * REST tests of getting and updating job executions and their children by the ChangeManager API.
 */
class ChangeManagerJobExecutionIT extends ChangeManagerTestBase {

  @DisplayName("should return bad request on put when no job execution passed in body")
  @Test
  void shouldReturnBadRequestOnPut_whenNoJobExecutionPassedInBody() {
    // when & then
    putRequest(JOB_EXECUTION_PATH + UUID.randomUUID(), new JsonObject().toString())
      .statusCode(HttpStatus.SC_UNPROCESSABLE_CONTENT);
  }

  @DisplayName("should return not found on put when record does not exist")
  @Test
  void shouldReturnNotFoundOnPut_whenRecordDoesNotExist() {
    // given
    var jobExecution = notExistingJobExecution();

    // when & then
    putJobExecution(jobExecution).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should update single parent on put")
  @Test
  void shouldUpdateSingleParentOnPut() {
    // given
    var singleParent = initSingleJobExecution();
    assertThat(singleParent.getSubordinationType()).isEqualTo(JobExecution.SubordinationType.PARENT_SINGLE);
    singleParent.setJobProfileInfo(marcJobsProfileInfo());

    // when & then
    putJobExecution(singleParent)
      .statusCode(HttpStatus.SC_OK)
      .body("id", is(singleParent.getId()))
      .body("jobProfileInfo.name", is(singleParent.getJobProfileInfo().getName()));
  }

  @DisplayName("should return not found on get by id when record does not exist")
  @Test
  void shouldReturnNotFoundOnGetById_whenRecordDoesNotExist() {
    // when & then
    getRequest(JOB_EXECUTION_PATH + notExistingJobExecution().getId()).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return job execution on get by id")
  @Test
  void shouldReturnJobExecutionOnGetById() {
    // given
    var jobExecutionId = initJobExecutions(2, 3).getFirst().getId();

    // when & then
    getJobExecution(jobExecutionId)
      .body("id", is(jobExecutionId))
      .body("hrId", greaterThanOrEqualTo(0))
      .body("runBy.firstName", notNullValue())
      .body("runBy.lastName", notNullValue());
  }

  @DisplayName("should return not found on get children by id when job execution does not exist")
  @Test
  void shouldReturnNotFoundOnGetChildrenById_whenJobExecutionDoesNotExist() {
    // when & then
    getRequest(JOB_EXECUTION_PATH + UUID.randomUUID() + CHILDREN_PATH).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return all children of multiple parent on get children by id")
  @Test
  void shouldReturnAllChildrenOfMultipleParentOnGetChildrenById() {
    // given
    var parent = initMultipleParent(25, 26);

    // when & then
    assertChildren(getRequest(JOB_EXECUTION_PATH + parent.getId() + CHILDREN_PATH), 25, 25);
  }

  @DisplayName("should return limited collection on get children by id")
  @Test
  void shouldReturnLimitedCollectionOnGetChildrenById() {
    // given
    var parent = initMultipleParent(25, 26);

    // when & then
    assertChildren(getRequest(JOB_EXECUTION_PATH + parent.getId() + CHILDREN_PATH + "?limit=15"), 15, 25);
  }

  @DisplayName("should return empty collection on get children by id when job execution has no children")
  @ParameterizedTest(name = "should return empty collection on get children by id in case of {2}")
  @CsvSource({
    "1, 1, single parent, PARENT_SINGLE",
    "3, 4, child, CHILD"
  })
  void shouldReturnEmptyCollectionOnGetChildrenById(int files, int expectedJobExecutions, String caseName,
                                                    JobExecution.SubordinationType type) {
    // given
    var jobExecution = findBySubordinationType(initJobExecutions(files, expectedJobExecutions), type);

    // when & then
    getRequest(JOB_EXECUTION_PATH + jobExecution.getId() + CHILDREN_PATH)
      .statusCode(HttpStatus.SC_OK)
      .body("jobExecutions", empty())
      .body("totalRecords", is(0));
  }

  @DisplayName("should update multiple parent on put")
  @Test
  void shouldUpdateMultipleParentOnPut() {
    // given
    var multipleParent = initMultipleParent(2, 3);
    multipleParent.setJobProfileInfo(marcJobsProfileInfo());
    var expectedName = multipleParent.getJobProfileInfo().getName();

    // when
    var response = putJobExecution(multipleParent);

    // then
    response.statusCode(HttpStatus.SC_OK)
      .body("id", is(multipleParent.getId()))
      .body("jobProfileInfo.name", is(expectedName));
    getJobExecution(multipleParent.getId()).body("jobProfileInfo.name", is(expectedName));
  }

  @DisplayName("should not update multiple parent status on put")
  @Test
  void shouldNotUpdateMultipleParentStatusOnPut() {
    // given
    var multipleParent = initMultipleParent(2, 3);
    multipleParent.setStatus(JobExecution.Status.PARSING_IN_PROGRESS);

    // when
    var response = putJobExecution(multipleParent);

    // then
    response.statusCode(HttpStatus.SC_BAD_REQUEST);
    getJobExecution(multipleParent.getId())
      .body("status", is(JobExecution.Status.PARENT.name()))
      .body("uiStatus", is(JobExecution.UiStatus.PARENT.name()));
  }

  @DisplayName("should not update status to parent on put")
  @Test
  void shouldNotUpdateStatusToParentOnPut() {
    // given
    var jobExecution = initSingleJobExecution();
    jobExecution.setStatus(JobExecution.Status.PARENT);

    // when
    var response = putJobExecution(jobExecution);

    // then
    response.statusCode(HttpStatus.SC_BAD_REQUEST);
    getJobExecution(jobExecution.getId())
      .body("status", is(JobExecution.Status.NEW.name()))
      .body("uiStatus", is(JobExecution.UiStatus.INITIALIZATION.name()));
  }

  @DisplayName("should update single parent on put when snapshot update failed")
  @Test
  void shouldUpdateSingleParentOnPut_whenSnapshotUpdateFailed() {
    // given
    stubSnapshotUpdateFailure();
    var singleParent = initSingleJobExecution();
    assertThat(singleParent.getSubordinationType()).isEqualTo(JobExecution.SubordinationType.PARENT_SINGLE);
    singleParent.setJobProfileInfo(marcJobsProfileInfo());

    // when & then
    putJobExecution(singleParent).statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR);
  }

  private static JobProfileInfo marcJobsProfileInfo() {
    return new JobProfileInfo().withId(DEFAULT_INSTANCE_JOB_PROFILE_ID).withName("Marc jobs profile");
  }

  private static JobExecution notExistingJobExecution() {
    var id = "5105b55a-b9a3-4f76-9402-a5243ea63c95";
    return new JobExecution()
      .withId(id)
      .withHrId(1000)
      .withParentJobId(id)
      .withSubordinationType(JobExecution.SubordinationType.PARENT_SINGLE)
      .withStatus(JobExecution.Status.NEW)
      .withUiStatus(JobExecution.UiStatus.INITIALIZATION)
      .withSourcePath("importMarc.mrc")
      .withJobProfileInfo(marcJobsProfileInfo())
      .withUserId(UUID.randomUUID().toString());
  }

  private JobExecution initMultipleParent(int files, int expectedJobExecutions) {
    return findBySubordinationType(initJobExecutions(files, expectedJobExecutions),
      JobExecution.SubordinationType.PARENT_MULTIPLE);
  }

  private void assertChildren(ValidatableResponse response, int expectedSize, int expectedTotal) {
    response.statusCode(HttpStatus.SC_OK)
      .body("jobExecutions.size()", is(expectedSize))
      .body("totalRecords", is(expectedTotal))
      .body("jobExecutions*.subordinationType", everyItem(is(JobExecution.SubordinationType.CHILD.name())));
  }
}
