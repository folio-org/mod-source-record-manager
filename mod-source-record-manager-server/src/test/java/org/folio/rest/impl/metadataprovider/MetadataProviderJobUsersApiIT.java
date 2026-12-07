package org.folio.rest.impl.metadataprovider;

import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static org.folio.rest.jaxrs.model.JobExecution.Status.CANCELLED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.COMMITTED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.FILE_UPLOADED;
import static org.folio.rest.jaxrs.model.JobExecution.SubordinationType.COMPOSITE_CHILD;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyString;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

import io.restassured.response.ValidatableResponse;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.JobExecution;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of the users of job executions.
 */
class MetadataProviderJobUsersApiIT extends MetadataProviderJobApiBase {

  private static final String GET_UNIQUE_USERS_INFO = "/metadata-provider/jobExecutions/users";

  @DisplayName("should return empty users info collection")
  @Test
  void shouldReturnEmptyUsersInfoCollection() {
    // when
    var response = getUsers();

    // then
    response
      .body("jobExecutionUsersInfo", empty())
      .body("totalRecords", is(0));
  }

  @DisplayName("should return users info collection for jobs with final status")
  @Test
  void shouldReturnUsersInfoCollectionForJobsWithFinalStatus() {
    // given
    var statuses = List.of(COMMITTED, JobExecution.Status.ERROR, CANCELLED, FILE_UPLOADED);
    var children = postChildJobs(statuses.size());
    IntStream.range(0, children.size()).forEach(i -> putJobExecution(children.get(i)
      .withStatus(statuses.get(i))
      .withUserId(UUID.randomUUID().toString())));
    // users are expected only for the COMMITTED, ERROR and CANCELLED jobs, not for FILE_UPLOADED
    int expectedUsersNumber = statuses.size() - 1;

    // when
    var response = getUsers();

    // then
    response
      .body("jobExecutionUsersInfo[0].userId", notNullValue())
      .body("jobExecutionUsersInfo[0].jobUserFirstName", is("DIKU"))
      .body("jobExecutionUsersInfo[0].jobUserLastName", is("ADMINISTRATOR"))
      .body("jobExecutionUsersInfo.size()", is(expectedUsersNumber))
      .body("totalRecords", is(expectedUsersNumber));
  }

  @DisplayName("should return users info collection when users first name is null")
  @Test
  void shouldReturnUsersInfoCollection_whenUsersFirstNameIsNull() {
    // given
    stubUserWithoutFirstName();
    postChildJobs(5).forEach(jobExecution -> putJobExecution(jobExecution.withStatus(COMMITTED)));

    // when
    var response = getUsers();

    // then
    response
      .body("jobExecutionUsersInfo[0].userId", notNullValue())
      .body("jobExecutionUsersInfo[0].jobUserFirstName", emptyString())
      .body("jobExecutionUsersInfo[0].jobUserLastName", is("ADMINISTRATOR"))
      .body("totalRecords", is(1));
  }

  @DisplayName("should not return users for job executions marked as deleted")
  @Test
  void shouldNotReturnUsersForJobExecutionsMarkedAsDeleted() {
    // given
    var nonExpectedUserId = UUID.randomUUID().toString();
    var childJobs = postChildJobs(4);
    IntStream.range(0, childJobs.size()).forEach(i -> {
      var userId = (i % 2 == 0) ? nonExpectedUserId : UUID.randomUUID().toString();
      putJobExecution(childJobs.get(i).withUserId(userId).withStatus(COMMITTED));
    });
    markAsDeleted(childJobs.stream()
      .filter(job -> job.getUserId().equals(nonExpectedUserId))
      .map(JobExecution::getId)
      .toList());
    int expectedUsersNumber = childJobs.size() / 2;

    // when
    var response = getUsers();

    // then
    response
      .body("jobExecutionUsersInfo.size()", is(expectedUsersNumber))
      .body("jobExecutionUsersInfo*.userId", everyItem(not(is(nonExpectedUserId))))
      .body("totalRecords", is(expectedUsersNumber));
  }

  @DisplayName("should not return users for parent job executions")
  @Test
  void shouldNotReturnUsersForParentJobExecutions() {
    // given
    markAsDeleted(postChildJobs(3).stream().map(JobExecution::getId).toList());

    // when
    var response = getUsers();

    // then
    response
      .body("jobExecutionUsersInfo.size()", is(0))
      .body("totalRecords", is(0));
  }

  @DisplayName("should not return users for composite parent job executions when children marked as deleted")
  @Test
  void shouldNotReturnUsersForCompositeParentJobExecutions_whenChildrenMarkedAsDeleted() {
    // given
    var jobExecutions = constructAndPostCompositeInitJobExecutionRqDto("test-name", 1);
    jobExecutions.forEach(jobExecution -> putJobExecution(jobExecution.withStatus(COMMITTED)));
    markAsDeleted(jobExecutions.stream()
      .filter(job -> job.getSubordinationType().equals(COMPOSITE_CHILD))
      .map(JobExecution::getId)
      .toList());

    // when
    var response = getUsers();

    // then
    response
      .body("jobExecutionUsersInfo.size()", is(0))
      .body("totalRecords", is(0));
  }

  private ValidatableResponse getUsers() {
    return given()
      .when()
      .get(GET_UNIQUE_USERS_INFO)
      .then()
      .statusCode(HttpStatus.SC_OK);
  }

  private void stubUserWithoutFirstName() {
    var user = new JsonObject()
      .put("username", "diku_admin")
      .put("personal", new JsonObject().put("firstName", null).put("lastName", "ADMINISTRATOR"));
    var userResponse = new JsonObject()
      .put("users", new JsonArray().add(user))
      .put("totalRecords", 1);
    WIRE_MOCK.stubFor(get(GET_USER_URL + OKAPI_USER_ID).willReturn(okJson(userResponse.encode())));
  }
}
