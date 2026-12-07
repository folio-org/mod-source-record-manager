package org.folio.rest.impl.changemanager;

import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;

import io.vertx.core.json.JsonObject;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitJobExecutionsRsDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of job execution initialization by the ChangeManager API.
 */
class ChangeManagerInitJobExecutionIT extends ChangeManagerTestBase {

  @DisplayName("should init single parent job execution when one file posted")
  @Test
  void shouldInitSingleParentJobExecution_whenOneFilePosted() {
    // when
    var response = constructAndPostInitJobExecutionRqDto(1);

    // then
    var parentSingle = assertSingleJobExecution(response);
    assertThat(parentSingle.getSubordinationType()).isEqualTo(JobExecution.SubordinationType.PARENT_SINGLE);
    assertNewParent(parentSingle);
    assertThat(parentSingle.getSourcePath()).isEqualTo("importBib1.bib");
    assertThat(parentSingle.getFileName()).isEqualTo("importBib1.bib");
  }

  @DisplayName("should init job execution with job profile when job profile is given")
  @Test
  void shouldInitJobExecutionWithJobProfile_whenJobProfileIsGiven() {
    // given
    var requestDto = onlineRequest()
      .withJobProfileInfo(marcJobProfileInfo(DEFAULT_INSTANCE_JOB_PROFILE_ID, "Test Profile"));

    // when
    var response = postOnlineRequest(requestDto);

    // then
    var parentSingle = assertSingleJobExecution(response);
    assertNewParentWithUser(parentSingle);
    assertThat(parentSingle.getJobProfileInfo()).isNotNull();
  }

  @DisplayName("should init single parent job execution when online source has no job profile")
  @Test
  void shouldInitSingleParentJobExecution_whenOnlineSourceHasNoJobProfile() {
    // given
    var requestDto = onlineRequest();

    // when
    var response = postOnlineRequest(requestDto);

    // then
    var parentSingle = assertSingleJobExecution(response);
    assertNewParentWithUser(parentSingle);
  }

  @DisplayName("should init parent and child job executions when two files posted")
  @Test
  void shouldInitParentAndChildJobExecutions_whenTwoFilesPosted() {
    // when
    var response = constructAndPostInitJobExecutionRqDto(2);

    // then
    var parentJobExecutionId = response.getParentJobExecutionId();
    assertThat(parentJobExecutionId).isNotNull();
    assertThat(response.getJobExecutions()).hasSize(3);
    assertThat(response.getJobExecutions())
      .filteredOn(job -> job.getSubordinationType() == JobExecution.SubordinationType.PARENT_MULTIPLE)
      .hasSize(1)
      .allSatisfy(this::assertMultipleParent);
    assertThat(response.getJobExecutions())
      .filteredOn(job -> job.getSubordinationType() != JobExecution.SubordinationType.PARENT_MULTIPLE)
      .hasSize(2)
      .allSatisfy(job -> assertChild(job, parentJobExecutionId))
      .extracting(JobExecution::getSourcePath, JobExecution::getFileName)
      .containsExactlyInAnyOrder(
        tuple("importBib1.bib", "importBib1.bib"),
        tuple("importBib2.bib", "importBib2.bib"));
  }

  @DisplayName("should return bad request when init job executions has no files")
  @Test
  void shouldReturnBadRequest_whenInitJobExecutionsHasNoFiles() {
    // given
    var requestDto = new InitJobExecutionsRqDto()
      .withUserId(UUID.randomUUID().toString())
      .withSourceType(InitJobExecutionsRqDto.SourceType.FILES);

    // when & then
    postRequest(JOB_EXECUTION_PATH, JsonObject.mapFrom(requestDto).toString())
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should init job executions when user has no personal information")
  @Test
  void shouldInitJobExecutions_whenUserHasNoPersonalInformation() {
    // given
    var userId = stubUserWithoutPersonalInformation();

    // when
    var parentJobExecutionId = postFilesInitRequest(userId);

    // then
    var username = userResponse.getJsonArray("users").getJsonObject(0).getString("username");
    getJobExecution(parentJobExecutionId)
      .body("id", is(parentJobExecutionId))
      .body("hrId", greaterThanOrEqualTo(0))
      .body("runBy.firstName", is(username))
      .body("runBy.lastName", is("SYSTEM"));
  }

  @DisplayName("should return error on post job execution when failed post snapshot to storage")
  @Test
  void shouldReturnErrorOnPostJobExecution_whenFailedPostSnapshotToStorage() {
    // given
    WIRE_MOCK.stubFor(post(SNAPSHOT_SERVICE_URL).willReturn(serverError()));
    var requestDto = filesInitRequest(OKAPI_USER_ID);

    // when & then
    postRequest(JOB_EXECUTION_PATH, JsonObject.mapFrom(requestDto).toString())
      .statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR);
  }

  private static InitJobExecutionsRqDto onlineRequest() {
    return new InitJobExecutionsRqDto()
      .withUserId(OKAPI_USER_ID)
      .withSourceType(InitJobExecutionsRqDto.SourceType.ONLINE);
  }

  private InitJobExecutionsRsDto postOnlineRequest(InitJobExecutionsRqDto requestDto) {
    return postRequest(JOB_EXECUTION_PATH, JsonObject.mapFrom(requestDto).toString())
      .extract().as(InitJobExecutionsRsDto.class);
  }

  private JobExecution assertSingleJobExecution(InitJobExecutionsRsDto response) {
    assertThat(response.getParentJobExecutionId()).isNotNull();
    assertThat(response.getJobExecutions()).hasSize(1);
    return response.getJobExecutions().getFirst();
  }

  private void assertParent(JobExecution parent) {
    assertThat(parent).isNotNull();
    assertThat(parent.getId()).isNotNull();
    assertThat(parent.getParentJobId()).isEqualTo(parent.getId());
    assertThat(parent.getSubordinationType())
      .isIn(JobExecution.SubordinationType.PARENT_SINGLE, JobExecution.SubordinationType.PARENT_MULTIPLE);
  }

  private void assertNewParent(JobExecution parent) {
    assertParent(parent);
    assertThat(parent.getStatus()).isEqualTo(JobExecution.Status.NEW);
  }

  private void assertNewParentWithUser(JobExecution parent) {
    assertNewParent(parent);
    assertThat(parent.getSubordinationType()).isEqualTo(JobExecution.SubordinationType.PARENT_SINGLE);
    assertThat(parent.getRunBy().getFirstName()).isNotNull();
    assertThat(parent.getRunBy().getLastName()).isNotNull();
  }

  private void assertMultipleParent(JobExecution parent) {
    assertParent(parent);
    assertThat(parent.getStatus()).isEqualTo(JobExecution.Status.PARENT);
  }

  private void assertChild(JobExecution child, String parentJobExecutionId) {
    assertThat(child).isNotNull();
    assertThat(child.getId()).isNotNull();
    assertThat(child.getParentJobId()).isNotNull();
    assertThat(parentJobExecutionId).isEqualTo(child.getParentJobId());
    assertThat(child.getStatus()).isEqualTo(JobExecution.Status.NEW);
    assertThat(child.getSubordinationType()).isEqualTo(JobExecution.SubordinationType.CHILD);
  }
}
