package org.folio.rest.impl.changemanager;

import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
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

/**
 * REST tests of assigning a job profile to a job execution by the ChangeManager API.
 */
class ChangeManagerJobProfileIT extends ChangeManagerTestBase {

  @DisplayName("should return not found on set job profile info")
  @Test
  void shouldReturnNotFoundOnSetJobProfileInfo() {
    // given
    var jobProfile = new JobProfileInfo().withId(DEFAULT_INSTANCE_JOB_PROFILE_ID).withName("marc");

    // when & then
    putRequest(JOB_EXECUTION_PATH + UUID.randomUUID() + JOB_PROFILE_PATH,
      JsonObject.mapFrom(jobProfile).toString())
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return bad request on set job profile info")
  @Test
  void shouldReturnBadRequestOnSetJobProfileInfo() {
    // given
    var jobProfile = new JobProfileInfo().withName("Nonsense");

    // when & then
    putRequest(JOB_EXECUTION_PATH + UUID.randomUUID() + JOB_PROFILE_PATH,
      JsonObject.mapFrom(jobProfile).toString())
      .statusCode(HttpStatus.SC_UNPROCESSABLE_CONTENT);
  }

  @DisplayName("should return bad request on set job profile info when job execution associated with job profile")
  @Test
  void shouldReturnBadRequestOnSetJobProfileInfo_whenJobExecutionAssociatedWithJobProfile() {
    // given
    var jobExecution = initSingleJobExecution();
    var jobProfile = new JobProfileInfo().withId(DEFAULT_INSTANCE_JOB_PROFILE_ID).withName("marc");
    assignJobProfile(jobExecution.getId(), jobProfile);

    // when & then
    putJobProfile(jobExecution.getId(), jobProfile).statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should mark job execution as error on set job profile info when creation profile wrapper failed")
  @Test
  void shouldMarkJobExecutionAsErrorOnSetJobProfileInfo_whenCreationProfileWrapperFailed() {
    // given
    var jobExecution = initSingleJobExecution();
    WIRE_MOCK.stubFor(post(urlPathMatching(PROFILE_SNAPSHOT_URL + "/.*")).willReturn(serverError()));
    var jobProfile = new JobProfileInfo().withId(DEFAULT_INSTANCE_JOB_PROFILE_ID).withName("marc");

    // when
    var response = putJobProfile(jobExecution.getId(), jobProfile);

    // then
    response.statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR);
    getJobExecution(jobExecution.getId())
      .body("status", is(JobExecution.Status.ERROR.value()))
      .body("errorStatus", is(JobExecution.ErrorStatus.PROFILE_SNAPSHOT_CREATING_ERROR.value()));
  }

  @DisplayName("should set job profile info for job execution")
  @Test
  void shouldSetJobProfileInfoForJobExecution() {
    // given
    var jobExecution = initSingleJobExecution();
    var jobProfile = new JobProfileInfo().withId(DEFAULT_INSTANCE_JOB_PROFILE_ID).withName("Default job profile");

    // when
    var response = putJobProfile(jobExecution.getId(), jobProfile);

    // then
    assertJobProfile(response, jobProfile);
    assertJobProfile(getJobExecution(jobExecution.getId()), jobProfile);
  }

  private void assertJobProfile(ValidatableResponse response, JobProfileInfo expected) {
    response.statusCode(HttpStatus.SC_OK)
      .body("jobProfileInfo.id", is(expected.getId()))
      .body("jobProfileInfo.name", is(expected.getName()))
      .body("jobProfileSnapshotWrapper", notNullValue());
  }
}
