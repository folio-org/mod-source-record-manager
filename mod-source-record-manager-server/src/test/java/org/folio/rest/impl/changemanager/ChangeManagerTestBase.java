package org.folio.rest.impl.changemanager;

import static com.github.tomakehurst.wiremock.client.WireMock.created;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.kafka.KafkaRecordPredicates.valueContains;

import com.github.tomakehurst.wiremock.client.WireMock;
import io.restassured.response.ValidatableResponse;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.HttpStatus;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfile;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;

/**
 * Common stubs, test data and requests of the ChangeManager API tests.
 */
abstract class ChangeManagerTestBase extends AbstractIntegrationTest {

  protected static final String RECORDS_PATH = "/records";
  protected static final String CHILDREN_PATH = "/children";
  protected static final String STATUS_PATH = "/status";
  protected static final String JOB_PROFILE_PATH = "/jobProfile";

  protected static final String CORRECT_RAW_RECORD_1 =
    TestResources.readString("src/test/resources/records/marc/bib-journal-of-ecclesiastical-history.mrc");

  protected static final String DEFAULT_INSTANCE_JOB_PROFILE_ID = "e34d7b92-9b83-11eb-a8b3-0242ac130003";
  protected static final String DEFAULT_MARC_HOLDINGS_JOB_PROFILE_ID = "80898dee-449f-44dd-9c8e-37d5eb469b1d";

  private static final String JOB_PROFILE_ID = UUID.randomUUID().toString();

  protected final JsonObject userResponse = new JsonObject()
    .put("users", new JsonArray().add(new JsonObject().put("username", "diku_admin")))
    .put("totalRecords", 1);

  protected void stubJobProfile(String id, String name) {
    WIRE_MOCK.stubFor(get("/data-import-profiles/jobProfiles/" + id + "?withRelations=false&")
      .willReturn(ok().withBody(Json.encode(new JobProfile().withId(id).withName(name)))));
  }

  protected void stubProfileSnapshot(ProfileSnapshotWrapper snapshot) {
    var anyProfileSnapshot = urlPathMatching(PROFILE_SNAPSHOT_URL + "/.*");
    WIRE_MOCK.stubFor(post(anyProfileSnapshot).willReturn(created().withBody(Json.encode(snapshot))));
    WIRE_MOCK.stubFor(get(anyProfileSnapshot).willReturn(ok().withBody(Json.encode(snapshot))));
  }

  protected void stubSnapshotUpdateFailure() {
    WIRE_MOCK.stubFor(put(urlPathMatching(SNAPSHOT_SERVICE_URL + "/.*")).willReturn(serverError()));
  }

  protected static RawRecordsDto marcRawRecordsDto(String rawRecord) {
    return new RawRecordsDto()
      .withId(UUID.randomUUID().toString())
      .withRecordsMetadata(new RecordsMetadata()
        .withLast(false)
        .withCounter(15)
        .withContentType(RecordsMetadata.ContentType.MARC_RAW))
      .withInitialRecords(List.of(new InitialRecord().withRecord(rawRecord)));
  }

  protected static RawRecordsDto bibRawRecordsDtoWithTotal() {
    var dto = marcRawRecordsDto(CORRECT_RAW_RECORD_1);
    dto.getRecordsMetadata().setTotal(15);
    return dto;
  }

  protected static JobProfileInfo marcJobProfileInfo(String id, String name) {
    return new JobProfileInfo().withName(name).withId(id).withDataType(JobProfileInfo.DataType.MARC);
  }

  protected List<JobExecution> initJobExecutions(int filesNumber, int expectedJobExecutionsNumber) {
    var jobExecutions = constructAndPostInitJobExecutionRqDto(filesNumber).getJobExecutions();
    assertThat(jobExecutions).hasSize(expectedJobExecutionsNumber);
    return jobExecutions;
  }

  protected JobExecution initSingleJobExecution() {
    return initJobExecutions(1, 1).getFirst();
  }

  protected JobExecution initSingleJobExecutionWithMarcProfile() {
    var jobExecution = initSingleJobExecution();
    assignMarcJobProfile(jobExecution.getId());
    return jobExecution;
  }

  protected static JobExecution findBySubordinationType(List<JobExecution> jobExecutions,
                                                        JobExecution.SubordinationType type) {
    return jobExecutions.stream()
      .filter(jobExecution -> jobExecution.getSubordinationType() == type)
      .findFirst()
      .orElseThrow();
  }

  protected String stubUserWithoutPersonalInformation() {
    var userId = UUID.randomUUID().toString();
    WIRE_MOCK.stubFor(get(GET_USER_URL + userId).willReturn(okJson(userResponse.toString())));
    return userId;
  }

  protected static InitJobExecutionsRqDto filesInitRequest(String userId) {
    var files = Stream.of(Json.decodeValue(TestResources.readString(FILES_PATH), File[].class))
      .limit(1)
      .toList();
    var requestDto = new InitJobExecutionsRqDto()
      .withUserId(userId)
      .withSourceType(InitJobExecutionsRqDto.SourceType.FILES);
    requestDto.getFiles().addAll(files);
    return requestDto;
  }

  protected String postFilesInitRequest(String userId) {
    return postRequest(JOB_EXECUTION_PATH, JsonObject.mapFrom(filesInitRequest(userId)).toString())
      .statusCode(HttpStatus.SC_CREATED)
      .extract().path("parentJobExecutionId");
  }

  protected ValidatableResponse getJobExecution(String jobExecutionId) {
    return getRequest(JOB_EXECUTION_PATH + jobExecutionId).statusCode(HttpStatus.SC_OK);
  }

  protected ValidatableResponse putJobExecution(JobExecution jobExecution) {
    return putRequest(JOB_EXECUTION_PATH + jobExecution.getId(), JsonObject.mapFrom(jobExecution).toString());
  }

  protected ValidatableResponse putStatus(String jobExecutionId, StatusDto status) {
    return putRequest(JOB_EXECUTION_PATH + jobExecutionId + STATUS_PATH, JsonObject.mapFrom(status).toString());
  }

  protected ValidatableResponse putJobProfile(String jobExecutionId, JobProfileInfo jobProfile) {
    return putRequest(JOB_EXECUTION_PATH + jobExecutionId + JOB_PROFILE_PATH, jobProfile);
  }

  protected void assignJobProfile(String jobExecutionId, JobProfileInfo jobProfile) {
    putJobProfile(jobExecutionId, jobProfile).statusCode(HttpStatus.SC_OK);
  }

  protected void assignMarcJobProfile(String jobExecutionId) {
    assignJobProfile(jobExecutionId, marcJobProfileInfo(DEFAULT_INSTANCE_JOB_PROFILE_ID, "MARC records"));
  }

  protected ValidatableResponse postRecords(String jobExecutionId, RawRecordsDto rawRecordsDto) {
    return postRequest(JOB_EXECUTION_PATH + jobExecutionId + RECORDS_PATH, rawRecordsDto);
  }

  protected void postRecordsSuccessfully(String jobExecutionId, RawRecordsDto rawRecordsDto) {
    postRecords(jobExecutionId, rawRecordsDto).statusCode(HttpStatus.SC_NO_CONTENT);
  }

  protected ValidatableResponse deleteRecords(String jobExecutionId) {
    return deleteRequest(JOB_EXECUTION_PATH + jobExecutionId + RECORDS_PATH);
  }

  protected Event awaitEvent(DataImportEventTypes eventType, String jobExecutionId) {
    var records = awaitEvents(formatToKafkaTopicName(eventType.value()), valueContains(jobExecutionId), 1);
    return Json.decodeValue(records.getFirst().value(), Event.class);
  }

  @BeforeEach
  void stubChangeManagerDependencies() {
    stubJobProfile(DEFAULT_INSTANCE_JOB_PROFILE_ID, "Default job profile");
    stubJobProfile(DEFAULT_MARC_HOLDINGS_JOB_PROFILE_ID, "Default - Create Holdings and SRS MARC Holdings");
    stubJobProfile(JOB_PROFILE_ID, "not default job profile");
    WIRE_MOCK.stubFor(WireMock.post("/source-storage/batch/verified-records")
      .willReturn(ok().withBody(Json.encode(new JsonObject("{\"invalidMarcBibIds\" : [ \"111111\", \"222222\" ]}")))));
    WIRE_MOCK.stubFor(get("/linking-rules/instance-authority").willReturn(ok().withBody(Json.encode(List.of()))));
    WIRE_MOCK.stubFor(get("/user-tenants?limit=1")
      .willReturn(ok().withBody("{\"userTenants\":[{\"centralTenantId\":\"consortium\"}]}")));
  }
}
