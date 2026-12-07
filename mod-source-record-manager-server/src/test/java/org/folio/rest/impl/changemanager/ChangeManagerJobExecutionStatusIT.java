package org.folio.rest.impl.changemanager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.StatusDto.Status.COMMITTED;
import static org.folio.rest.jaxrs.model.StatusDto.Status.ERROR;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

import io.restassured.response.ValidatableResponse;
import io.vertx.core.json.JsonObject;
import java.util.Date;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitJobExecutionsRsDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.Status;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of job execution status updates by the ChangeManager API.
 */
class ChangeManagerJobExecutionStatusIT extends ChangeManagerTestBase {

  @DisplayName("should return not found on status update")
  @Test
  void shouldReturnNotFoundOnStatusUpdate() {
    // given
    var status = new StatusDto().withStatus(StatusDto.Status.NEW);

    // when & then
    putStatus(UUID.randomUUID().toString(), status).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return bad request on status update when no entity passed")
  @Test
  void shouldReturnBadRequestOnStatusUpdate_whenNoEntityPassed() {
    // when & then
    putRequest(JOB_EXECUTION_PATH + UUID.randomUUID() + STATUS_PATH, new JsonObject().toString())
      .statusCode(HttpStatus.SC_UNPROCESSABLE_CONTENT);
  }

  @DisplayName("should return bad request on status update")
  @Test
  void shouldReturnBadRequestOnStatusUpdate() {
    // given
    var status = new JsonObject().put("status", "Nonsense");

    // when & then
    putRequest(JOB_EXECUTION_PATH + UUID.randomUUID() + STATUS_PATH, status.toString())
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should update status of single parent")
  @Test
  void shouldUpdateStatusOfSingleParent() {
    // given
    var jobExecution = initSingleJobExecution();
    var status = new StatusDto().withStatus(StatusDto.Status.PARSING_IN_PROGRESS);

    // when
    var response = putStatus(jobExecution.getId(), status);

    // then
    assertStatus(response, status);
    assertStatus(getJobExecution(jobExecution.getId()), status);
  }

  @DisplayName("should update status of child")
  @Test
  void shouldUpdateStatusOfChild() {
    // given
    var child = findBySubordinationType(initJobExecutions(3, 4), JobExecution.SubordinationType.CHILD);
    var status = new StatusDto().withStatus(StatusDto.Status.PARSING_IN_PROGRESS);

    // when
    var response = putStatus(child.getId(), status);

    // then
    assertStatus(response, status);
    assertStatus(getJobExecution(child.getId()), status);
  }

  @DisplayName("should update status of composite parent")
  @Test
  void shouldUpdateStatusOfCompositeParent() {
    // given
    var executions = constructAndPostCompositeInitJobExecutionRqDto("test", 1);
    assertThat(executions).hasSize(2);
    var parent = executions.getFirst();
    var child = executions.get(1);

    // when child is updated to a non-completion state
    putStatus(child.getId(), new StatusDto().withStatus(StatusDto.Status.PARSING_IN_PROGRESS))
      .statusCode(HttpStatus.SC_OK);

    // then parent is not updated
    getJobExecution(parent.getId())
      .body("status", is(not(JobExecution.Status.COMMITTED.value())))
      .body("uiStatus", is(not(JobExecution.UiStatus.RUNNING_COMPLETE.value())));

    // when child is updated to a completion state
    commit(child.getId());

    // then parent is updated
    assertCommitted(parent.getId());
  }

  @DisplayName("should update status of composite parent multiple children")
  @Test
  void shouldUpdateStatusOfCompositeParentMultipleChildren() {
    // given
    var executions = constructAndPostCompositeInitJobExecutionRqDto("test", 2);
    assertThat(executions).hasSize(3);
    var parent = executions.getFirst();

    // when only the first child is completed
    commit(executions.get(1).getId());

    // then parent is not updated yet
    getJobExecution(parent.getId())
      .body("status", is(not(JobExecution.Status.COMMITTED.toString())))
      .body("uiStatus", is(not(JobExecution.UiStatus.RUNNING_COMPLETE.toString())));

    // when both children are completed
    commit(executions.get(2).getId());

    // then parent is completed
    assertCommitted(parent.getId());
  }

  @DisplayName("should not update status of composite unknown parent")
  @Test
  void shouldNotUpdateStatusOfCompositeUnknownParent() {
    // given
    var childRequestDto = new InitJobExecutionsRqDto()
      .withUserId(OKAPI_USER_ID)
      .withSourceType(InitJobExecutionsRqDto.SourceType.COMPOSITE)
      .withParentJobId("aaaaaaaa-bbbb-1ccc-8ddd-eeeeeeeeeeee")
      .withJobPartNumber(1)
      .withTotalJobParts(1);
    childRequestDto.getFiles().add(new File().withName("test"));
    var child = postRequest(JOB_EXECUTION_PATH, JsonObject.mapFrom(childRequestDto).toString())
      .extract().as(InitJobExecutionsRsDto.class)
      .getJobExecutions().getFirst();

    // when & then: completing the child attempts to update the parent, which does not exist
    putStatus(child.getId(), new StatusDto().withStatus(COMMITTED))
      .statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR);
  }

  @DisplayName("should set completed date to job execution on update status to error")
  @Test
  void shouldSetCompletedDateToJobExecutionOnUpdateStatusToError() {
    // given
    var jobExecution = initSingleParentWithUser();
    var status = fileProcessingError();

    // when
    var response = putStatus(jobExecution.getId(), status);

    // then
    assertErrorStatus(response, status);
    assertErrorStatus(getJobExecution(jobExecution.getId()), status);
  }

  @DisplayName("should set total zero to job execution on update status to error")
  @Test
  void shouldSetTotalZeroToJobExecutionOnUpdateStatusToError() {
    // given
    var jobExecution = initSingleParentWithUser();
    var status = fileProcessingError();

    // when
    var response = putStatus(jobExecution.getId(), status);

    // then
    assertErrorStatus(response, status);
    assertErrorStatus(getJobExecution(jobExecution.getId()), status)
      .body("progress.total", is(0));
  }

  @DisplayName("should not update status to parent")
  @Test
  void shouldNotUpdateStatusToParent() {
    // given
    var jobExecution = initSingleJobExecution();

    // when
    var response = putStatus(jobExecution.getId(), new StatusDto().withStatus(StatusDto.Status.PARENT));

    // then
    response.statusCode(HttpStatus.SC_BAD_REQUEST);
    getJobExecution(jobExecution.getId())
      .body("status", is(jobExecution.getStatus().name()))
      .body("uiStatus", is(jobExecution.getUiStatus().name()));
  }

  @DisplayName("should not update status of parent multiple")
  @Test
  void shouldNotUpdateStatusOfParentMultiple() {
    // given
    var parent = findBySubordinationType(initJobExecutions(3, 4), JobExecution.SubordinationType.PARENT_MULTIPLE);

    // when
    var response = putStatus(parent.getId(), new StatusDto().withStatus(StatusDto.Status.PARSING_IN_PROGRESS));

    // then
    response.statusCode(HttpStatus.SC_BAD_REQUEST);
    getJobExecution(parent.getId())
      .body("status", is(JobExecution.Status.PARENT.name()))
      .body("uiStatus", is(JobExecution.UiStatus.PARENT.name()));
  }

  private static StatusDto fileProcessingError() {
    return new StatusDto().withStatus(ERROR).withErrorStatus(StatusDto.ErrorStatus.FILE_PROCESSING_ERROR);
  }

  private JobExecution initSingleParentWithUser() {
    var jobExecution = initSingleJobExecution();
    assertThat(jobExecution.getSubordinationType()).isEqualTo(JobExecution.SubordinationType.PARENT_SINGLE);
    assertThat(jobExecution.getRunBy().getFirstName()).isNotNull();
    assertThat(jobExecution.getRunBy().getLastName()).isNotNull();
    return jobExecution;
  }

  private void commit(String jobExecutionId) {
    putStatus(jobExecutionId, new StatusDto().withStatus(COMMITTED)).statusCode(HttpStatus.SC_OK);
  }

  private void assertCommitted(String jobExecutionId) {
    getJobExecution(jobExecutionId)
      .body("status", is(JobExecution.Status.COMMITTED.toString()))
      .body("uiStatus", is(JobExecution.UiStatus.RUNNING_COMPLETE.toString()));
  }

  private ValidatableResponse assertStatus(ValidatableResponse response, StatusDto expected) {
    return response.statusCode(HttpStatus.SC_OK)
      .body("status", is(expected.getStatus().name()))
      .body("uiStatus", is(Status.valueOf(expected.getStatus().name()).getUiStatus()));
  }

  private ValidatableResponse assertErrorStatus(ValidatableResponse response, StatusDto expected) {
    return assertStatus(response, expected)
      .body("errorStatus", is(expected.getErrorStatus().toString()))
      .body("completedDate", notNullValue(Date.class));
  }
}
