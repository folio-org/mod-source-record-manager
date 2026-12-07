package org.folio.rest.impl.metadataprovider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.JobExecution.SubordinationType.PARENT_MULTIPLE;
import static org.folio.rest.jaxrs.model.JobProfileInfo.DataType.MARC;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.oneOf;

import io.restassured.response.ValidatableResponse;
import io.restassured.specification.RequestSpecification;
import io.vertx.core.json.JsonObject;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionDto;
import org.folio.rest.jaxrs.model.JobExecutionDtoCollection;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.Status;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of listing and filtering of job executions.
 */
class MetadataProviderJobExecutionApiIT extends MetadataProviderJobApiBase {

  @DisplayName("should return empty list when no job executions exist")
  @Test
  void shouldReturnEmptyList_whenNoJobExecutionsExist() {
    // when
    var response = getJobExecutions(given());

    // then
    response
      .body("jobExecutions", empty())
      .body("totalRecords", is(0));
  }

  @DisplayName("should return all job executions on get when no query is specified")
  @Test
  void shouldReturnAllJobExecutionsOnGet_whenNoQueryIsSpecified() {
    // given
    // the PARENT_MULTIPLE job execution is not expected in the response
    int expectedNumber = constructAndPostInitJobExecutionRqDto(5).getJobExecutions().size() - 1;

    // when
    var response = getJobExecutions(given());

    // then
    response
      .body("jobExecutions.size()", is(expectedNumber))
      .body("totalRecords", is(expectedNumber));
  }

  @DisplayName("should return limited collection on get with limit")
  @Test
  void shouldReturnLimitedCollectionOnGetWithLimit() {
    // given
    // the PARENT_MULTIPLE job execution is not expected in the response
    int expectedNumber = constructAndPostInitJobExecutionRqDto(5).getJobExecutions().size() - 1;

    // when
    var response = getJobExecutions(given()
      .queryParam("limit", 2));

    // then
    response
      .body("jobExecutions.size()", is(2))
      .body("totalRecords", is(expectedNumber));
  }

  @DisplayName("should not return discarded in collection")
  @Test
  void shouldNotReturnDiscardedInCollection() {
    // given
    int expectedNotDiscardedNumber = 2;
    var children = postChildJobs(5);
    var discardedStatus = new StatusDto().withStatus(StatusDto.Status.DISCARDED);
    children.subList(0, children.size() - expectedNotDiscardedNumber).forEach(jobExecution ->
      updateJobExecutionStatus(jobExecution, discardedStatus)
        .then()
        .statusCode(HttpStatus.SC_OK));

    // when
    var response = getJobExecutions(given()
      .queryParam("statusNot", Status.DISCARDED));

    // then
    response
      .body("jobExecutions.size()", is(expectedNotDiscardedNumber))
      .body("jobExecutions*.status", everyItem(not(StatusDto.Status.DISCARDED.name())))
      .body("totalRecords", is(expectedNotDiscardedNumber));
  }

  @DisplayName("should not return hidden in collection")
  @Test
  void shouldNotReturnHiddenInCollection() {
    // given
    int expectedNotHiddenNumber = 2;
    var children = postChildJobs(5);
    children.subList(0, children.size() - expectedNotHiddenNumber).forEach(this::hideJobExecution);

    // when
    var response = getJobExecutions(given().queryParam("statusNot", Status.DISCARDED));

    // then
    var collection = response.extract().as(JobExecutionDtoCollection.class);
    assertThat(collection.getTotalRecords()).isEqualTo(expectedNotHiddenNumber);
  }

  @DisplayName("should return filtered collection by hr id or file name on get")
  @Test
  void shouldReturnFilteredCollectionByHrIdOrFileNameOnGet() {
    // given
    // the PARENT_MULTIPLE job execution is not expected in the response
    var expectedHrid = postAndGetAnyChildHrid();

    // when
    var response = getJobExecutions(given()
      .queryParam("hrid", expectedHrid)
      .queryParam("fileName", "*importBib5*"));

    // then
    response
      .body("jobExecutions.size()", is(2))
      .body("totalRecords", is(2))
      .body("jobExecutions*.hrId", hasItem(is(expectedHrid)))
      .body("jobExecutions*.fileName", hasItem(is("importBib5.bib")));
  }

  @DisplayName("should return filtered collection by case insensitive file name on get")
  @Test
  void shouldReturnFilteredCollectionByCaseInsensitiveFileNameOnGet() {
    // given
    constructAndPostInitJobExecutionRqDto(5);

    // when
    var response = getJobExecutions(given()
      .queryParam("fileName", "*ImPoRtbib5*"));

    // then
    response
      .body("jobExecutions.size()", is(1))
      .body("totalRecords", is(1))
      .body("jobExecutions[0].fileName", is("importBib5.bib"));
  }

  @DisplayName("should return filtered collection by hr id on get")
  @Test
  void shouldReturnFilteredCollectionByHrIdOnGet() {
    // given
    // the PARENT_MULTIPLE job execution is not expected in the response
    var expectedHrid = postAndGetAnyChildHrid();

    // when
    var response = getJobExecutions(given()
      .queryParam("hrid", expectedHrid));

    // then
    response
      .body("jobExecutions.size()", is(1))
      .body("totalRecords", is(1))
      .body("jobExecutions[0].hrId", is(expectedHrid));
  }

  @DisplayName("should return filtered collection by exclude job profile name on get")
  @Test
  void shouldReturnFilteredCollectionByExcludeJobProfileNameOnGet() {
    // given
    var children = postChildJobs(4);
    var profileNames = List.of("air", "Apple", "driver", "Zero");
    IntStream.range(0, children.size()).forEach(i -> putJobExecution(children.get(i)
      .withJobProfileInfo(marcProfile(UUID.randomUUID().toString(), profileNames.get(i)))));

    // when
    var response = getJobExecutions(given()
      .queryParam("excludeJobProfileName", "air"));

    // then
    response
      .body("jobExecutions.size()", is(3))
      .body("totalRecords", is(3));
  }

  @DisplayName("should return filtered collection by exclude job profile name with wildcard on get")
  @Test
  void shouldReturnFilteredCollectionByExcludeJobProfileNameWithWildcardOnGet() {
    // given
    constructAndPostInitJobExecutionRqDto(5);

    // when
    var response = getJobExecutions(given()
      .queryParam("excludeJobProfileName", "importBib*"));

    // then
    response
      .body("jobExecutions.size()", is(0))
      .body("totalRecords", is(0));
  }

  @DisplayName("should return filtered collection by file name on get")
  @Test
  void shouldReturnFilteredCollectionByFileNameOnGet() {
    // given
    constructAndPostInitJobExecutionRqDto(5);

    // when
    var response = getJobExecutions(given()
      .queryParam("fileName", "*importBib3.bib"));

    // then
    response
      .body("jobExecutions.size()", is(1))
      .body("totalRecords", is(1))
      .body("jobExecutions[0].fileName", is("importBib3.bib"));
  }

  @DisplayName("should return filtered collection by excluding specified file names on get")
  @Test
  void shouldReturnFilteredCollectionByExcludingSpecifiedFileNamesOnGet() {
    // given
    constructAndPostInitJobExecutionRqDto(5);

    // when
    var response = getJobExecutions(given()
      .queryParam("fileNameNotAny", "importBib3.bib", "importBib4.bib"));

    // then
    response
      .body("jobExecutions.size()", is(3))
      .body("totalRecords", is(3))
      .body("jobExecutions*.fileName", everyItem(not(oneOf("importBib3.bib", "importBib4.bib"))));
  }

  @DisplayName("should not return job executions without specified profile id")
  @Test
  void shouldNotReturnJobExecutionsWithoutSpecifiedProfileId() {
    // given
    var profileId = "d0ebb7b0-2f0f-11eb-adc1-0242ac120002";
    var created = constructAndPostInitJobExecutionRqDto(4).getJobExecutions();
    var children = childrenOf(created);
    IntStream.range(0, children.size()).forEach(i -> {
      var id = (i % 2 == 0) ? profileId : UUID.randomUUID().toString();
      children.get(i).withJobProfileInfo(marcProfile(id, "test"));
      putJobExecution(created.get(i));
    });
    int expectedNumber = children.size() / 2;

    // when
    var response = getJobExecutions(given()
      .queryParam("profileIdNotAny", profileId));

    // then
    response
      .body("jobExecutions.size()", is(expectedNumber))
      .body("totalRecords", is(expectedNumber))
      .body("jobExecutions*.jobProfileInfo.id", everyItem(not(is(profileId))));
  }

  @DisplayName("should return filtered collection by completed date on get")
  @Test
  void shouldReturnFilteredCollectionByCompletedDateOnGet() {
    // given
    var children = postChildJobs(8);
    var dateFrom = new Date();
    var dateTo = Date.from(Instant.now().plus(1, ChronoUnit.DAYS));
    IntStream.range(0, children.size()).forEach(i -> {
      var completedDate = i % 2 == 0 ? new Date() : Date.from(dateFrom.toInstant().plus(2, ChronoUnit.DAYS));
      putJobExecution(children.get(i).withCompletedDate(completedDate));
    });
    int expectedNumber = children.size() / 2;

    // when
    var response = getJobExecutions(given()
      .queryParam("completedAfter", formatUtcDate(dateFrom))
      .queryParam("completedBefore", formatUtcDate(dateTo)));

    // then
    var completedDates = response
      .body("jobExecutions.size()", is(expectedNumber))
      .body("totalRecords", is(expectedNumber))
      .extract().as(JobExecutionDtoCollection.class)
      .getJobExecutions().stream()
      .map(JobExecutionDto::getCompletedDate)
      .toList();
    assertThat(completedDates).allSatisfy(item -> assertThat(item).isAfterOrEqualTo(dateFrom));
    assertThat(completedDates).allSatisfy(item -> assertThat(item).isBeforeOrEqualTo(dateTo));
  }

  @DisplayName("should return filtered collection by profile id on get")
  @Test
  void shouldReturnFilteredCollectionByProfileIdOnGet() {
    // given
    var profileId1 = "d0ebb7b0-2f0f-11eb-adc1-0242ac120002";
    var profileId2 = "91f9b8d6-d80e-4727-9783-73fb53e3c786";
    var children = postChildJobs(4);
    putJobExecution(children.get(0).withJobProfileInfo(marcProfile(profileId1, "test")));
    putJobExecution(children.get(1).withJobProfileInfo(marcProfile(profileId2, "test")));

    // when
    var response = getJobExecutions(given()
      .queryParam("profileIdAny", profileId1, profileId2));

    // then
    response
      .body("jobExecutions.size()", is(2))
      .body("totalRecords", is(2))
      .body("jobExecutions*.jobProfileInfo.id", hasItem(is(profileId1)))
      .body("jobExecutions*.jobProfileInfo.id", hasItem(is(profileId2)));
  }

  @DisplayName("should return filtered collection by user id on get")
  @Test
  void shouldReturnFilteredCollectionByUserIdOnGet() {
    // given
    var userId = "d0ebb7b0-2f0f-11eb-adc1-0242ac120002";
    var children = postChildJobs(4);
    IntStream.iterate(0, i -> i < children.size(), i -> i + 2)
      .forEach(i -> putJobExecution(children.get(i).withUserId(userId)));
    int expectedNumber = children.size() / 2;

    // when
    var response = getJobExecutions(given()
      .queryParam("userId", userId));

    // then
    response
      .body("jobExecutions.size()", is(expectedNumber))
      .body("totalRecords", is(expectedNumber))
      .body("jobExecutions*.userId", everyItem(is(userId)));
  }

  @DisplayName("should not return deleted job execution records")
  @Test
  void shouldNotReturnDeletedJobExecutionRecords() {
    // given
    var jobExecution = constructAndPostInitJobExecutionRqDto(1).getJobExecutions().getFirst();
    putJobExecution(jobExecution);
    var deleteResponse = returnDeletedJobExecutionResponse(new String[] {jobExecution.getId()});
    assertThat(deleteResponse.getJobExecutionDetails().getFirst().getJobExecutionId()).isEqualTo(jobExecution.getId());
    assertThat(deleteResponse.getJobExecutionDetails().getFirst().getIsDeleted()).isTrue();

    // when
    var response = getJobExecutions(given().queryParam("hrid", jobExecution.getHrId()));

    // then
    response
      .body("jobExecutions", empty())
      .body("totalRecords", is(0));
  }

  private static JobProfileInfo marcProfile(String id, String name) {
    return new JobProfileInfo().withId(id).withName(name).withDataType(MARC);
  }

  private static String formatUtcDate(Date date) {
    return DateTimeFormatter.ofPattern("yyyy-MM-dd")
      .format(ZonedDateTime.ofInstant(date.toInstant(), ZoneOffset.UTC));
  }

  private Integer postAndGetAnyChildHrid() {
    return constructAndPostInitJobExecutionRqDto(5).getJobExecutions().stream()
      .filter(job -> !job.getSubordinationType().equals(PARENT_MULTIPLE))
      .findAny()
      .map(JobExecution::getHrId)
      .orElseThrow();
  }

  private void hideJobExecution(JobExecution jobExecution) {
    jobExecution.setJobProfileInfo(new JobProfileInfo()
      .withId(UUID.randomUUID().toString())
      .withName("Marc jobs profile")
      .withHidden(true));
    given()
      .body(JsonObject.mapFrom(jobExecution).encode())
      .when()
      .put(JOB_EXECUTION_PATH + jobExecution.getId())
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("id", is(jobExecution.getId()));
  }

  private ValidatableResponse getJobExecutions(RequestSpecification request) {
    return request
      .when()
      .get(GET_JOB_EXECUTIONS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK);
  }
}
