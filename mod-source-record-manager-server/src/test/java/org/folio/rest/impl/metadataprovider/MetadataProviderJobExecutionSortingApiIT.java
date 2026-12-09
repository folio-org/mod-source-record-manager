package org.folio.rest.impl.metadataprovider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.JobExecution.Status.CANCELLED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.COMMITTED;
import static org.folio.rest.jaxrs.model.JobProfileInfo.DataType.MARC;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.is;

import io.restassured.specification.RequestSpecification;
import io.vertx.core.json.JsonObject;
import java.util.Comparator;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionDto;
import org.folio.rest.jaxrs.model.JobExecutionDtoCollection;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.Progress;
import org.folio.rest.jaxrs.model.RunBy;
import org.folio.services.Status;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of the sorting of the job execution list.
 */
class MetadataProviderJobExecutionSortingApiIT extends MetadataProviderJobApiBase {

  @DisplayName("should return sorted job executions on get when sort by is specified")
  @Test
  void shouldReturnSortedJobExecutionsOnGet_whenSortByIsSpecified() {
    // given
    var created = constructAndPostInitJobExecutionRqDto(5).getJobExecutions();
    IntStream.range(0, created.size())
      .forEach(i -> putJobExecution(created.get(i).withCompletedDate(new Date(1234567892000L + i))));
    // the PARENT_MULTIPLE job execution is not expected in the response
    int expectedNumber = created.size() - 1;

    // when
    var jobExecutions = getJobExecutions(given()
      .queryParam("uiStatusAny", "INITIALIZATION")
      .queryParam("sortBy", "completed_date,desc"));

    // then
    assertThat(jobExecutions).hasSize(expectedNumber);
    assertThat(jobExecutions.subList(0, 4))
      .extracting(JobExecutionDto::getCompletedDate)
      .isSortedAccordingTo(Comparator.reverseOrder())
      .doesNotHaveDuplicates();
  }

  @DisplayName("should return sorted job executions on get when sort by started date")
  @Test
  void shouldReturnSortedJobExecutionsOnGet_whenSortByStartedDate() {
    // given
    var created = constructAndPostInitJobExecutionRqDto(5).getJobExecutions();
    IntStream.range(0, created.size())
      .forEach(i -> putJobExecution(created.get(i).withStartedDate(new Date(1234567892000L + i))));
    // the PARENT_MULTIPLE job execution is not expected in the response
    int expectedNumber = created.size() - 1;

    // when
    var jobExecutions = getJobExecutions(given()
      .queryParam("uiStatusAny", "INITIALIZATION")
      .queryParam("sortBy", "started_date,desc"));

    // then
    assertThat(jobExecutions).hasSize(expectedNumber);
    assertThat(jobExecutions.subList(0, 4))
      .extracting(JobExecutionDto::getStartedDate)
      .isSortedAccordingTo(Comparator.reverseOrder())
      .doesNotHaveDuplicates();
  }

  @DisplayName("should return filtered and sorted job executions on get when condition and sort by is specified")
  @Test
  void shouldReturnFilteredAndSortedJobExecutionsOnGet_whenConditionAndSortByIsSpecified() {
    // given
    var created = constructAndPostInitJobExecutionRqDto(8).getJobExecutions();
    var children = childrenOf(created);
    IntStream.iterate(0, i -> i < children.size(), i -> i + 2).forEach(i -> children.get(i)
      .withStatus(COMMITTED)
      .withUiStatus(JobExecution.UiStatus.RUNNING_COMPLETE));
    IntStream.range(0, children.size())
      .forEach(i -> putJobExecution(created.get(i).withCompletedDate(new Date(1234567892000L + i))));

    // when
    var response = given()
      .queryParam("uiStatusAny", JobExecution.UiStatus.RUNNING_COMPLETE)
      .queryParam("statusAny", Status.COMMITTED, Status.ERROR)
      .queryParam("sortBy", "completed_date,desc")
      .get(GET_JOB_EXECUTIONS_PATH);

    // then
    var jobExecutions = response.then()
      .statusCode(HttpStatus.SC_OK)
      .body("jobExecutions*.status", everyItem(is(COMMITTED.value())))
      .body("jobExecutions*.uiStatus", everyItem(is(JobExecution.UiStatus.RUNNING_COMPLETE.value())))
      .extract().as(JobExecutionDtoCollection.class)
      .getJobExecutions();
    assertThat(jobExecutions).hasSize(children.size() / 2);
    assertThat(jobExecutions.subList(0, 4))
      .extracting(JobExecutionDto::getCompletedDate)
      .isSortedAccordingTo(Comparator.reverseOrder())
      .doesNotHaveDuplicates();
  }

  @DisplayName("should return sorted job executions by total progress on get")
  @Test
  void shouldReturnSortedJobExecutionsByTotalProgressOnGet() {
    // given
    var created = constructAndPostInitJobExecutionRqDto(4).getJobExecutions();
    var children = childrenOf(created);
    IntStream.range(0, children.size())
      .forEach(i -> putJobExecution(created.get(i).withProgress(new Progress().withTotal(i * 5))));

    // when
    var jobExecutions = getJobExecutions(given()
      .queryParam("sortBy", "progress_total,desc"));

    // then
    assertThat(jobExecutions).hasSize(children.size());
    assertThat(jobExecutions.subList(0, 4))
      .extracting(jobExecution -> jobExecution.getProgress().getTotal())
      .isSortedAccordingTo(Comparator.reverseOrder())
      .doesNotHaveDuplicates();
  }

  @DisplayName("should return sorted descending job executions by status on get")
  @Test
  void shouldReturnSortedDescendingJobExecutionsByStatusOnGet() {
    // given
    int expectedNumber = putJobsWithStatusAndProgress();

    // when
    var jobExecutions = getJobExecutions(given()
      .queryParam("sortBy", "status,desc"));

    // then
    assertThat(jobExecutions).hasSize(expectedNumber);
    assertThat(currentProgress(jobExecutions, 0)).isLessThan(currentProgress(jobExecutions, 1));
    assertThat(currentProgress(jobExecutions, 2)).isLessThan(currentProgress(jobExecutions, 3));
    assertThat(jobExecutions.subList(0, 4))
      .extracting(JobExecutionDto::getStatus)
      .isSortedAccordingTo(Comparator.reverseOrder());
  }

  @DisplayName("should return sorted ascending job executions by status on get")
  @Test
  void shouldReturnSortedAscendingJobExecutionsByStatusOnGet() {
    // given
    int expectedNumber = putJobsWithStatusAndProgress();

    // when
    var jobExecutions = getJobExecutions(given()
      .queryParam("sortBy", "status,asc"));

    // then
    assertThat(jobExecutions).hasSize(expectedNumber);
    assertThat(currentProgress(jobExecutions, 1)).isGreaterThan(currentProgress(jobExecutions, 2));
    assertThat(currentProgress(jobExecutions, 2)).isGreaterThan(currentProgress(jobExecutions, 3));
    assertThat(jobExecutions.subList(0, 4))
      .extracting(JobExecutionDto::getStatus)
      .isSorted();
  }

  @DisplayName("should return sorted collection by multiple fields on get")
  @Test
  void shouldReturnSortedCollectionByMultipleFieldsOnGet() {
    // given
    var created = constructAndPostInitJobExecutionRqDto(4).getJobExecutions();
    var children = childrenOf(created);
    IntStream.range(0, children.size()).forEach(i -> putJobExecution(created.get(i)
      .withRunBy(new RunBy().withFirstName("John").withLastName("Doe-" + i))));

    // when
    var jobExecutions = getJobExecutions(given()
      .queryParam("sortBy", "job_user_first_name,asc")
      .queryParam("sortBy", "job_user_last_name,desc"));

    // then
    assertThat(jobExecutions).hasSize(children.size());
    assertThat(jobExecutions.subList(0, 4))
      .extracting(jobExecution -> jobExecution.getRunBy().getLastName())
      .isSortedAccordingTo(Comparator.reverseOrder())
      .doesNotHaveDuplicates();
  }

  @DisplayName("should return bad request when invalid sortable field is specified")
  @Test
  void shouldReturnBadRequest_whenInvalidSortableFieldIsSpecified() {
    // when & then
    given()
      .when()
      .queryParam("sortBy", "obviousWrongField,asc")
      .get(GET_JOB_EXECUTIONS_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should return bad request when sort order is invalid")
  @Test
  void shouldReturnBadRequest_whenSortOrderIsInvalid() {
    // when & then
    given()
      .when()
      .queryParam("sortBy", "job_user_first_name,ascending")
      .get(GET_JOB_EXECUTIONS_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should return case insensitively sorted collection by job profile name")
  @Test
  void shouldReturnCaseInsensitivelySortedCollectionByJobProfileName() {
    // given
    var children = postChildJobs(4);
    var profileNames = List.of("air", "Apple", "driver", "Zero");
    IntStream.range(0, children.size()).forEach(i -> putJobExecution(children.get(i)
      .withJobProfileInfo(new JobProfileInfo()
        .withId(UUID.randomUUID().toString())
        .withName(profileNames.get(i))
        .withDataType(MARC))));

    // when
    var jobExecutions = getJobExecutions(given()
      .queryParam("sortBy", "job_profile_name,asc"));

    // then
    assertThat(jobExecutions).hasSize(children.size());
    assertThat(jobExecutions.subList(0, 4))
      .extracting(jobExecution -> jobExecution.getJobProfileInfo().getName().toLowerCase())
      .isSorted()
      .doesNotHaveDuplicates();
  }

  // C367935: Sorting "No File name" records on data import logs
  @DisplayName("should sort no file name records alphabetically when sorting by file name")
  @Test
  void shouldSortNoFileNameRecordsAlphabetically_whenSortingByFileName() {
    // given
    List.of("A_file.mrc", "File2.mrc", "Z_File.mrc").forEach(fileName -> postJobExecution(new InitJobExecutionsRqDto()
      .withFiles(List.of(new File().withName(fileName)))
      .withUserId(OKAPI_USER_ID)
      .withSourceType(InitJobExecutionsRqDto.SourceType.FILES)));
    // for a single record import the service sets the file name to "No file name"
    postJobExecution(new InitJobExecutionsRqDto()
      .withUserId(OKAPI_USER_ID)
      .withSourceType(InitJobExecutionsRqDto.SourceType.ONLINE));

    // when
    var ascending = getJobExecutions(given().queryParam("sortBy", "file_name,asc"));
    var descending = getJobExecutions(given().queryParam("sortBy", "file_name,desc"));

    // then "No file name" is sorted among the N's, not put at either end
    assertThat(ascending)
      .extracting(JobExecutionDto::getFileName)
      .containsExactly("A_file.mrc", "File2.mrc", "No file name", "Z_File.mrc");
    assertThat(descending)
      .extracting(JobExecutionDto::getFileName)
      .containsExactly("Z_File.mrc", "No file name", "File2.mrc", "A_file.mrc");
  }

  private static int currentProgress(List<JobExecutionDto> jobExecutions, int index) {
    return jobExecutions.get(index).getProgress().getCurrent();
  }

  /**
   * Gives the child jobs different statuses and a growing current progress, returns their number.
   */
  private int putJobsWithStatusAndProgress() {
    var created = constructAndPostInitJobExecutionRqDto(5).getJobExecutions();
    var children = childrenOf(created);
    var statuses = List.of(COMMITTED, CANCELLED, CANCELLED, JobExecution.Status.ERROR, JobExecution.Status.ERROR);
    IntStream.range(0, children.size()).forEach(i -> putJobExecution(created.get(i)
      .withProgress(new Progress().withCurrent(i * 5))
      .withStatus(statuses.get(i))));
    return children.size();
  }

  private void postJobExecution(InitJobExecutionsRqDto request) {
    given()
      .body(JsonObject.mapFrom(request).encode())
      .when()
      .post(JOB_EXECUTION_PATH);
  }

  private List<JobExecutionDto> getJobExecutions(RequestSpecification request) {
    return request
      .when()
      .get(GET_JOB_EXECUTIONS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .extract().as(JobExecutionDtoCollection.class)
      .getJobExecutions();
  }
}
