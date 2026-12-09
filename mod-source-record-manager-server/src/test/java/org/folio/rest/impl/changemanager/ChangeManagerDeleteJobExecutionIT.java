package org.folio.rest.impl.changemanager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.is;

import io.restassured.response.ValidatableResponse;
import java.util.List;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.DeleteJobExecutionsReq;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.StatusDto;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of deleting job executions by the ChangeManager API.
 */
class ChangeManagerDeleteJobExecutionIT extends ChangeManagerTestBase {

  @DisplayName("should delete job execution when single id posted")
  @Test
  void shouldDeleteJobExecution_whenSingleIdPosted() {
    // given
    var parentJobExecutionId = postFilesInitRequest(stubUserWithoutPersonalInformation());

    // when
    var response = deleteJobExecutions(new DeleteJobExecutionsReq().withIds(List.of(parentJobExecutionId)));

    // then
    response.statusCode(HttpStatus.SC_OK)
      .body("jobExecutionDetails.isDeleted.getFirst()", is(true))
      .body("jobExecutionDetails.jobExecutionId.getFirst()", is(parentJobExecutionId));
  }

  @DisplayName("should delete job executions when multiple ids posted")
  @Test
  void shouldDeleteJobExecutions_whenMultipleIdsPosted() {
    // given
    var userId = stubUserWithoutPersonalInformation();
    var firstId = postFilesInitRequest(userId);
    var secondId = postFilesInitRequest(userId);

    // when
    var response = deleteJobExecutions(new DeleteJobExecutionsReq().withIds(List.of(firstId, secondId)));

    // then
    response.statusCode(HttpStatus.SC_OK)
      .body("jobExecutionDetails.jobExecutionId.getFirst()", is(firstId))
      .body("jobExecutionDetails.isDeleted.getFirst()", is(true))
      .body("jobExecutionDetails.jobExecutionId.get(1)", is(secondId))
      .body("jobExecutionDetails.isDeleted.get(1)", is(true));
  }

  @DisplayName("should return internal server error when delete ids are null")
  @Test
  void shouldReturnInternalServerError_whenDeleteIdsAreNull() {
    // when & then
    deleteJobExecutions("{\"ids\":null}").statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR);
  }

  @DisplayName("should return bad request when delete body is incorrect")
  @Test
  void shouldReturnBadRequest_whenDeleteBodyIsIncorrect() {
    // when & then
    deleteJobExecutions("{\"ids\":\"15065ccd-c305-4961-a411-8359e0b5a87b\"}").statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should not find job execution when it is deleted")
  @Test
  void shouldNotFindJobExecution_whenItIsDeleted() {
    // given
    var deletedId = constructAndPostInitJobExecutionRqDto(1).getParentJobExecutionId();
    var keptId = constructAndPostInitJobExecutionRqDto(1).getParentJobExecutionId();

    // when
    deleteAndVerify(deletedId);

    // then
    getRequest(JOB_EXECUTION_PATH + deletedId).statusCode(HttpStatus.SC_NOT_FOUND);
    getJobExecution(keptId);
  }

  @DisplayName("should not return any children of any parent on get children by id for deleted logs")
  @Test
  void shouldNotReturnAnyChildrenOfAnyParentOnGetChildrenByIdForDeletedLogs() {
    // given
    var parent = findBySubordinationType(initJobExecutions(25, 26), JobExecution.SubordinationType.PARENT_MULTIPLE);
    deleteAndVerify(parent.getId());

    // when & then
    getRequest(JOB_EXECUTION_PATH + parent.getId() + CHILDREN_PATH).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should not update status of deleted records")
  @Test
  void shouldNotUpdateStatusOfDeletedRecords() {
    // given
    var child = findBySubordinationType(initJobExecutions(3, 4), JobExecution.SubordinationType.CHILD);
    deleteAndVerify(child.getId());

    // when & then
    putStatus(child.getId(), new StatusDto().withStatus(StatusDto.Status.PARSING_IN_PROGRESS))
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should not update job profile of deleted records")
  @Test
  void shouldNotUpdateJobProfileOfDeletedRecords() {
    // given
    var jobExecution = initSingleJobExecution();
    deleteAndVerify(jobExecution.getId());

    // when & then
    putJobProfile(jobExecution.getId(), marcJobProfileInfo(DEFAULT_INSTANCE_JOB_PROFILE_ID, "MARC records"))
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should not update job execution of deleted records")
  @Test
  void shouldNotUpdateJobExecutionOfDeletedRecords() {
    // given
    var jobExecution = initSingleJobExecution();
    deleteAndVerify(jobExecution.getId());

    // when & then
    putRequest(JOB_EXECUTION_PATH + jobExecution.getId(), jobExecution).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  private ValidatableResponse deleteJobExecutions(Object body) {
    return given().body(body).when().delete(JOB_EXECUTION_PATH).then();
  }

  private void deleteAndVerify(String jobExecutionId) {
    var details = returnDeletedJobExecutionResponse(new String[] {jobExecutionId}).getJobExecutionDetails();
    assertThat(details.getFirst().getJobExecutionId()).isEqualTo(jobExecutionId);
    assertThat(details.getFirst().getIsDeleted()).isTrue();
  }
}
