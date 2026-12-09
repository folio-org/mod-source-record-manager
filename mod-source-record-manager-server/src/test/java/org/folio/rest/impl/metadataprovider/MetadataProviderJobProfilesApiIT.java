package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JobExecution.Status.CANCELLED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.COMMITTED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.FILE_UPLOADED;
import static org.folio.rest.jaxrs.model.JobProfileInfo.DataType.MARC;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

import io.restassured.response.ValidatableResponse;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of the job profiles of job executions.
 */
class MetadataProviderJobProfilesApiIT extends MetadataProviderJobApiBase {

  private static final String GET_JOB_PROFILES_PATH = "/metadata-provider/jobExecutions/jobProfiles";

  @DisplayName("should return empty job profiles collection when no job executions exist")
  @Test
  void shouldReturnEmptyJobProfilesCollection_whenNoJobExecutionsExist() {
    // when
    var response = getJobProfiles();

    // then
    response
      .body("jobProfilesInfo", empty())
      .body("totalRecords", is(0));
  }

  @DisplayName("should return job profiles for job executions with final status")
  @Test
  void shouldReturnJobProfilesForJobExecutionsWithFinalStatus() {
    // given
    var nonExpectedJobProfileId = UUID.randomUUID().toString();
    var statuses = List.of(COMMITTED, JobExecution.Status.ERROR, CANCELLED, FILE_UPLOADED);
    var profileIds = List.of(UUID.randomUUID().toString(), UUID.randomUUID().toString(),
      UUID.randomUUID().toString(), nonExpectedJobProfileId);
    var childJobs = postChildJobs(statuses.size());
    IntStream.range(0, childJobs.size()).forEach(i -> putJobExecution(childJobs.get(i)
      .withStatus(statuses.get(i))
      .withJobProfileInfo(marcProfile(profileIds.get(i)))));
    // profiles are expected only for the COMMITTED, ERROR and CANCELLED jobs, not for FILE_UPLOADED
    int expectedProfilesNumber = statuses.size() - 1;

    // when
    var response = getJobProfiles();

    // then
    response
      .body("jobProfilesInfo.size()", is(expectedProfilesNumber))
      .body("jobProfilesInfo*.id", everyItem(not(is(nonExpectedJobProfileId))))
      .body("totalRecords", is(expectedProfilesNumber));
  }

  @DisplayName("should return limited related profiles collection on get with limit")
  @Test
  void shouldReturnLimitedRelatedProfilesCollectionOnGetWithLimit() {
    // given
    int uniqueJobProfilesAmount = 5;
    int limitNumber = 3;
    postChildJobs(uniqueJobProfilesAmount).forEach(jobExecution -> putJobExecution(jobExecution
      .withJobProfileInfo(new JobProfileInfo().withId(UUID.randomUUID().toString()).withName("Marc jobs profile"))
      .withStatus(COMMITTED)));

    // when
    var response = given()
      .param("limit", limitNumber)
      .when()
      .get(GET_JOB_PROFILES_PATH)
      .then();

    // then
    response
      .statusCode(HttpStatus.SC_OK)
      .body("jobProfilesInfo", hasSize(limitNumber))
      .body("totalRecords", is(uniqueJobProfilesAmount));
  }

  @DisplayName("should return bad request on get with incorrect request param")
  @Test
  void shouldReturnBadRequestOnGetWithIncorrectRequestParam() {
    // when & then
    given()
      .param("limit", "asc")
      .when()
      .get(GET_JOB_PROFILES_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should not return job profiles for job executions marked as deleted")
  @Test
  void shouldNotReturnJobProfilesForJobExecutionsMarkedAsDeleted() {
    // given
    var nonExpectedJobProfileId = UUID.randomUUID().toString();
    var childJobs = postChildJobs(4);
    IntStream.range(0, childJobs.size()).forEach(i -> {
      var id = (i % 2 == 0) ? nonExpectedJobProfileId : UUID.randomUUID().toString();
      putJobExecution(childJobs.get(i).withStatus(COMMITTED).withJobProfileInfo(marcProfile(id)));
    });
    markAsDeleted(childJobs.stream()
      .filter(job -> job.getJobProfileInfo().getId().equals(nonExpectedJobProfileId))
      .map(JobExecution::getId)
      .toList());
    int expectedProfilesNumber = childJobs.size() / 2;

    // when
    var response = getJobProfiles();

    // then
    response
      .body("jobProfilesInfo.size()", is(expectedProfilesNumber))
      .body("jobProfilesInfo*.id", everyItem(not(is(nonExpectedJobProfileId))))
      .body("totalRecords", is(expectedProfilesNumber));
  }

  private static JobProfileInfo marcProfile(String id) {
    return new JobProfileInfo().withId(id).withName("test").withDataType(MARC);
  }

  private ValidatableResponse getJobProfiles() {
    return given()
      .when()
      .get(GET_JOB_PROFILES_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK);
  }
}
