package org.folio.rest.impl.changemanager;

import static com.github.tomakehurst.wiremock.client.WireMock.created;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.kafka.KafkaRecordPredicates.valueContains;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MATCH_PROFILE;
import static org.folio.support.ReferenceDataStubs.AUTHORITY_NOTE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.AUTHORITY_SOURCE_FILES_URL;
import static org.folio.support.ReferenceDataStubs.CALL_NUMBER_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.CLASSIFICATION_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.CONTRIBUTOR_NAME_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.CONTRIBUTOR_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.ELECTRONIC_ACCESS_URL;
import static org.folio.support.ReferenceDataStubs.FIELD_PROTECTION_SETTINGS_URL;
import static org.folio.support.ReferenceDataStubs.HOLDINGS_NOTE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.HOLDINGS_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.IDENTIFIER_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.ILL_POLICIES_URL;
import static org.folio.support.ReferenceDataStubs.INSTANCE_ALTERNATIVE_TITLE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.INSTANCE_DATE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.INSTANCE_FORMATS_URL;
import static org.folio.support.ReferenceDataStubs.INSTANCE_NOTE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.INSTANCE_RELATIONSHIP_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.INSTANCE_STATUSES_URL;
import static org.folio.support.ReferenceDataStubs.INSTANCE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.ITEM_DAMAGED_STATUSES_URL;
import static org.folio.support.ReferenceDataStubs.ITEM_NOTE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.LOAN_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.LOCATIONS_URL;
import static org.folio.support.ReferenceDataStubs.MATERIAL_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.MODE_OF_ISSUANCE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.NATURE_OF_CONTENT_TERMS_URL;
import static org.folio.support.ReferenceDataStubs.STATISTICAL_CODES_URL;
import static org.folio.support.ReferenceDataStubs.STATISTICAL_CODE_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.SUBJECT_SOURCES_URL;
import static org.folio.support.ReferenceDataStubs.SUBJECT_TYPES_URL;
import static org.folio.support.ReferenceDataStubs.TENANT_TIME_ZONE_SETTINGS_URL;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import io.restassured.response.ValidatableResponse;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.kafka.common.header.Header;
import org.folio.HttpStatus;
import org.folio.MatchProfile;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.rest.jaxrs.model.ActionProfile;
import org.folio.rest.jaxrs.model.DataImportEventPayload;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.Progress;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.rest.jaxrs.model.RunBy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * REST tests of posting chunks of raw records to a job execution by the ChangeManager API.
 */
class ChangeManagerRawRecordsIT extends ChangeManagerTestBase {

  private static final String RAW_DTO_PATH = "src/test/resources/org/folio/rest/rawRecordsDto.json";
  private static final String CORRECT_RAW_RECORD_2 =
    TestResources.readString("src/test/resources/records/marc/bib-01314nam.mrc");
  private static final String CORRECT_RAW_RECORD_3 =
    TestResources.readString("src/test/resources/records/marc/bib-game-on-hollywood.mrc");
  private static final String CORRECT_MARC_HOLDINGS_RAW_RECORD =
    TestResources.readString("src/test/resources/records/marc/holdings-valid.mrc");
  private static final String RAW_RECORD_WITH_999_FF_S_SUBFIELD =
    TestResources.readString("src/test/resources/records/marc/bib-with-999-ff.mrc");

  private static final List<String> FAILING_MAPPING_PARAMETER_URLS = List.of(
    IDENTIFIER_TYPES_URL, INSTANCE_TYPES_URL, CLASSIFICATION_TYPES_URL, ELECTRONIC_ACCESS_URL, INSTANCE_FORMATS_URL,
    CONTRIBUTOR_NAME_TYPES_URL, CONTRIBUTOR_TYPES_URL, INSTANCE_NOTE_TYPES_URL, INSTANCE_ALTERNATIVE_TITLE_TYPES_URL,
    MODE_OF_ISSUANCE_TYPES_URL, INSTANCE_STATUSES_URL, NATURE_OF_CONTENT_TERMS_URL, INSTANCE_RELATIONSHIP_TYPES_URL,
    HOLDINGS_TYPES_URL, HOLDINGS_NOTE_TYPES_URL, ILL_POLICIES_URL, CALL_NUMBER_TYPES_URL, STATISTICAL_CODES_URL,
    STATISTICAL_CODE_TYPES_URL, LOCATIONS_URL, MATERIAL_TYPES_URL, ITEM_DAMAGED_STATUSES_URL, LOAN_TYPES_URL,
    ITEM_NOTE_TYPES_URL, AUTHORITY_NOTE_TYPES_URL, AUTHORITY_SOURCE_FILES_URL, FIELD_PROTECTION_SETTINGS_URL,
    TENANT_TIME_ZONE_SETTINGS_URL);

  private static final List<String> MAPPING_PARAMETER_URLS = Stream.concat(
    FAILING_MAPPING_PARAMETER_URLS.stream(),
    Stream.of(SUBJECT_SOURCES_URL, SUBJECT_TYPES_URL, INSTANCE_DATE_TYPES_URL)).toList();

  @DisplayName("should return bad request on post when no dto passed in body")
  @Test
  void shouldReturnBadRequestOnPost_whenNoDtoPassedInBody() {
    // when & then
    postRequest(JOB_EXECUTION_PATH + UUID.randomUUID() + RECORDS_PATH, new JsonObject().toString())
      .statusCode(HttpStatus.SC_UNPROCESSABLE_CONTENT);
  }

  @DisplayName("should return error on post raw records when job execution does not exist")
  @Test
  void shouldReturnErrorOnPostRawRecords_whenJobExecutionDoesNotExist() {
    // when & then
    postRecords(UUID.randomUUID().toString(), bibRawRecordsDtoWithTotal()).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should process chunk of raw records")
  @Test
  void shouldProcessChunkOfRawRecords() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();
    var rawRecordsDto = bibRawRecordsDtoWithTotal();

    // when
    postRecordsSuccessfully(jobExecution.getId(), rawRecordsDto);

    // then
    assertParsingInProgress(jobExecution.getId(), rawRecordsDto);
    assertParsedBibEventPublished(jobExecution.getId());
  }

  @DisplayName("should process chunk of raw records with999 subfield by accept instance id parameter")
  @Test
  void shouldProcessChunkOfRawRecordsWith999SubfieldByAcceptInstanceIdParameter() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();
    var path = JOB_EXECUTION_PATH + jobExecution.getId() + RECORDS_PATH + "?acceptInstanceId=true";

    // when & then
    postRequest(path, marcRawRecordsDto(RAW_RECORD_WITH_999_FF_S_SUBFIELD)).statusCode(HttpStatus.SC_NO_CONTENT);
  }

  @DisplayName("should process chunk of raw records with duplicated tags")
  @Test
  void shouldProcessChunkOfRawRecordsWithDuplicatedTags() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();
    var rawRecordsDto = new JsonObject(TestResources.readString(RAW_DTO_PATH)).mapTo(RawRecordsDto.class)
      .withId(UUID.randomUUID().toString());

    // when
    postRecordsSuccessfully(jobExecution.getId(), rawRecordsDto);

    // then
    assertStarted(jobExecution.getId(), rawRecordsDto);
  }

  @DisplayName("should process chunks and request for mapping parameters1 time")
  @Test
  void shouldProcessChunksAndRequestForMappingParameters1Time() {
    // given
    var jobExecution = initSingleJobExecution();
    stubRecordsStorageEcho();
    assignMarcJobProfile(jobExecution.getId());
    var rawRecordsDto = bibRawRecordsDtoWithTotal();

    // when
    postRecordsSuccessfully(jobExecution.getId(), rawRecordsDto);
    postRecords(jobExecution.getId(), rawRecordsDto).statusCode(HttpStatus.SC_BAD_REQUEST);

    // then
    assertParsingInProgress(jobExecution.getId(), rawRecordsDto);
    MAPPING_PARAMETER_URLS.forEach(url -> WIRE_MOCK.verify(1, getRequestedFor(urlEqualTo(url))));
  }

  @DisplayName("should fail the chunk and set the job execution status to ERROR "
               + "when request for mapping parameters fails")
  @Test
  void shouldFailChunkAndSetJobExecutionErrorStatus_whenRequestForMappingParametersFails() {
    // given
    var jobExecution = initSingleJobExecution();
    stubRecordsStorageEcho();
    FAILING_MAPPING_PARAMETER_URLS.forEach(url -> WIRE_MOCK.stubFor(get(url).willReturn(serverError())));
    assignMarcJobProfile(jobExecution.getId());
    var rawRecordsDto = bibRawRecordsDtoWithTotal();
    rawRecordsDto.getRecordsMetadata().setLast(true);

    // when
    postRecords(jobExecution.getId(), rawRecordsDto).statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR);

    // then
    assertStarted(jobExecution.getId(), rawRecordsDto)
      .body("status", is(JobExecution.Status.ERROR.name()));
  }

  @DisplayName("should process chunk of raw records when adding additional fields failed")
  @Test
  void shouldProcessChunkOfRawRecords_whenAddingAdditionalFieldsFailed() {
    // given
    var jobExecution = initSingleJobExecution();
    WIRE_MOCK.stubFor(put(PARSED_RECORDS_COLLECTION_URL).willReturn(serverError()));
    assignMarcJobProfile(jobExecution.getId());
    var rawRecordsDto = bibRawRecordsDtoWithTotal();

    // when
    postRecordsSuccessfully(jobExecution.getId(), rawRecordsDto);

    // then
    assertParsingInProgress(jobExecution.getId(), rawRecordsDto);
  }

  @DisplayName("should not parse chunk of raw records when record list empty")
  @Test
  void shouldNotParseChunkOfRawRecords_whenRecordListEmpty() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();
    var emptyDto = new RawRecordsDto()
      .withId(UUID.randomUUID().toString())
      .withRecordsMetadata(new RecordsMetadata()
        .withContentType(RecordsMetadata.ContentType.MARC_RAW)
        .withLast(false)
        .withCounter(1));

    // when & then
    postRecordsSuccessfully(jobExecution.getId(), emptyDto);
  }

  @DisplayName("should process last chunk of raw records")
  @Test
  void shouldProcessLastChunkOfRawRecords() {
    // given
    var jobExecution = initSingleJobExecution()
      .withRunBy(new RunBy().withFirstName("DIKU").withLastName("ADMINISTRATOR"))
      .withProgress(new Progress().withCurrent(1000).withTotal(1000))
      .withStartedDate(new Date());
    putRequest(JOB_EXECUTION_PATH + jobExecution.getId(), jobExecution).statusCode(HttpStatus.SC_OK);
    assignMarcJobProfile(jobExecution.getId());

    // when
    postRecordsSuccessfully(jobExecution.getId(), lastChunkDto());

    // then
    getJobExecution(jobExecution.getId());
  }

  @DisplayName(
    "should not post records to records storage when job profile snapshot contains update marc action profile")
  @Test
  void shouldNotPostRecordsToRecordsStorage_whenJobProfileSnapshotContainsUpdateMarcActionProfile() {
    // given
    var jobExecution = initSingleJobExecution();
    stubProfileSnapshot(updateMarcActionSnapshot());
    assignMarcJobProfile(jobExecution.getId());

    // when
    postRecordsSuccessfully(jobExecution.getId(), bibRawRecordsDtoWithTotal());

    // then
    getJobExecution(jobExecution.getId())
      .body("status", is(JobExecution.Status.PARSING_IN_PROGRESS.name()))
      .body("startedDate", notNullValue(Date.class));
    WIRE_MOCK.verify(0, postRequestedFor(urlEqualTo(RECORDS_SERVICE_URL)));
  }

  @DisplayName("should fill in record order when at least one record has no order")
  @ParameterizedTest(name = "should fill in record order when at least one {0} record has no order")
  @MethodSource("recordsForOrderFilling")
  void shouldFillInRecordOrder_whenAtLeastOneRecordHasNoOrder(String rawRecord) {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();

    // when
    postRecordsSuccessfully(jobExecution.getId(), partiallyOrderedDto(rawRecord));

    // then
    // holdings events mention MARC_BIBLIOGRAPHIC too, so the event is selected by the key of its payload
    var observed = awaitEvents(formatToKafkaTopicName(DI_INCOMING_MARC_BIB_RECORD_PARSED.value()),
      valueContains(jobExecution.getId())
        .and(consumed -> payloadOf(consumed.value()).getContext().containsKey("MARC_BIBLIOGRAPHIC")), 1);
    var eventPayload = payloadOf(observed.getFirst().value());
    var record = new JsonObject(eventPayload.getContext().get("MARC_BIBLIOGRAPHIC"));
    assertThat(record.getInteger("order").intValue()).isNotEqualTo(0);
  }

  @DisplayName("should process chunk of raw records when query param is false")
  @Test
  void shouldProcessChunkOfRawRecords_whenQueryParamIsFalse() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();

    // when
    postRecordsSuccessfully(jobExecution.getId(), lastChunkDto());

    // then
    getJobExecution(jobExecution.getId())
      .body("status", is(JobExecution.Status.PARSING_IN_PROGRESS.name()));
  }

  private static Stream<Arguments> recordsForOrderFilling() {
    return Stream.of(
      arguments(named("marc bib", CORRECT_RAW_RECORD_3)),
      arguments(named("marc authority", CORRECT_RAW_RECORD_3)),
      arguments(named("marc holdings", CORRECT_MARC_HOLDINGS_RAW_RECORD)));
  }

  private static DataImportEventPayload payloadOf(String eventJson) {
    var event = Json.decodeValue(eventJson, Event.class);
    return Json.decodeValue(event.getEventPayload(), DataImportEventPayload.class);
  }

  private static RawRecordsDto partiallyOrderedDto(String thirdRecord) {
    return new RawRecordsDto()
      .withId(UUID.randomUUID().toString())
      .withRecordsMetadata(new RecordsMetadata()
        .withLast(true)
        .withCounter(7)
        .withContentType(RecordsMetadata.ContentType.MARC_RAW))
      .withInitialRecords(List.of(
        new InitialRecord().withRecord(CORRECT_RAW_RECORD_1),
        new InitialRecord().withRecord(CORRECT_RAW_RECORD_2).withOrder(5),
        new InitialRecord().withRecord(thirdRecord).withOrder(6)));
  }

  private static RawRecordsDto lastChunkDto() {
    var dto = bibRawRecordsDtoWithTotal();
    dto.getRecordsMetadata().setLast(true);
    return dto;
  }

  private ProfileSnapshotWrapper updateMarcActionSnapshot() {
    var matchProfile = new MatchProfile().withName("match 999ff $s to 999ff $s");
    var updateMarcAction = new ActionProfile()
      .withName("update marc-bib")
      .withAction(ActionProfile.Action.UPDATE)
      .withFolioRecord(ActionProfile.FolioRecord.MARC_BIBLIOGRAPHIC);
    var actionWrapper = new ProfileSnapshotWrapper()
      .withContentType(ACTION_PROFILE)
      .withContent(JsonObject.mapFrom(updateMarcAction).getMap());
    var matchWrapper = new ProfileSnapshotWrapper()
      .withContentType(MATCH_PROFILE)
      .withContent(JsonObject.mapFrom(matchProfile).getMap())
      .withChildSnapshotWrappers(List.of(actionWrapper));
    return new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withProfileId(profiles.jobProfile.getId())
      .withContentType(JOB_PROFILE)
      .withContent(profiles.jobProfile)
      .withChildSnapshotWrappers(List.of(matchWrapper));
  }

  private void stubRecordsStorageEcho() {
    WIRE_MOCK.stubFor(post(RECORDS_SERVICE_URL)
      .willReturn(created().withBody("{{{request.body}}}").withTransformers("response-template")));
  }

  private ValidatableResponse assertStarted(String jobExecutionId, RawRecordsDto rawRecordsDto) {
    return getJobExecution(jobExecutionId)
      .body("runBy.firstName", is("DIKU"))
      .body("progress.total", is(rawRecordsDto.getRecordsMetadata().getTotal()))
      .body("startedDate", notNullValue(Date.class));
  }

  private void assertParsingInProgress(String jobExecutionId, RawRecordsDto rawRecordsDto) {
    assertStarted(jobExecutionId, rawRecordsDto)
      .body("status", is(JobExecution.Status.PARSING_IN_PROGRESS.name()));
  }

  private void assertParsedBibEventPublished(String jobExecutionId) {
    var consumerRecords = awaitEvents(formatToKafkaTopicName(DI_INCOMING_MARC_BIB_RECORD_PARSED.value()),
      valueContains(jobExecutionId), 1);
    assertThat(consumerRecords).hasSize(1);
    var event = Json.decodeValue(consumerRecords.getFirst().value(), Event.class);
    var eventPayload = Json.decodeValue(event.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_INCOMING_MARC_BIB_RECORD_PARSED.value());
    assertThat(eventPayload.getContext().get(MARC_BIBLIOGRAPHIC.value())).isNotNull();

    Header jobExecutionIdHeader = consumerRecords.getFirst().headers().lastHeader(DataImportHeaders.JOB_EXECUTION_ID);
    assertThat(jobExecutionIdHeader).isNotNull();
    assertThat(new String(jobExecutionIdHeader.value())).isEqualTo(jobExecutionId);
  }
}
