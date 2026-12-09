package org.folio.verticle.consumers;

import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.kafka.KafkaRecordPredicates.valueContains;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.awaitUntil;
import static org.folio.dataimport.util.DataImportContextKeys.ERROR;
import static org.folio.dataimport.util.DataImportContextKeys.INCOMING_RECORD_ID;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_EDIFACT_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_MARC_FOR_UPDATE_RECEIVED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_RAW_RECORDS_CHUNK_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_RAW_RECORDS_CHUNK_READ;
import static org.folio.rest.jaxrs.model.EntityType.EDIFACT_INVOICE;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MAPPING_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MATCH_PROFILE;
import static org.folio.rest.jaxrs.model.Record.RecordType.EDIFACT;

import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.matching.RegexPattern;
import com.github.tomakehurst.wiremock.matching.UrlPathPattern;
import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.folio.HttpStatus;
import org.folio.MatchDetail;
import org.folio.MatchProfile;
import org.folio.dao.JobExecutionSourceChunkDao;
import org.folio.dao.JournalRecordDao;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.ActionProfile;
import org.folio.rest.jaxrs.model.DataImportEventPayload;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.InitJobExecutionsRsDto;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionSourceChunk;
import org.folio.rest.jaxrs.model.JobProfile;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.MappingProfile;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.spring.SpringContextUtil;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class RawMarcChunkConsumersVerticleIT extends AbstractIntegrationTest {

  private static final String RAW_RECORD_WITH_999_FF_FIELD =
    TestResources.readString("src/test/resources/records/marc/bib-with-999-ff.mrc");
  private static final String RAW_MARC_HOLDINGS_RECORD =
    TestResources.readString("src/test/resources/records/marc/holdings-valid.mrc");
  private static final String CORRECT_RAW_RECORD =
    TestResources.readString("src/test/resources/records/marc/bib-journal-of-ecclesiastical-history.mrc");
  private static final String INVALID_RECORD =
    TestResources.readString("src/test/resources/records/marc/bib-invalid.mrc");
  private static final String RAW_EDIFACT_RECORD_PATH = "src/test/resources/records/edifact/565751us20210122.edi";
  private static final String JOB_PROFILE_PATH = "/jobProfile";
  private static final String JOB_PROFILE_ID = UUID.randomUUID().toString();
  private static final Duration NO_EVENT_PERIOD = Duration.ofSeconds(2);
  private final ActionProfile updateInstanceActionProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Update instance")
    .withAction(ActionProfile.Action.UPDATE)
    .withFolioRecord(ActionProfile.FolioRecord.INSTANCE);
  private final MatchProfile matchProfileMarcBibToInstance =
    new MatchProfile().withMatchDetails(List.of(new MatchDetail()
      .withIncomingRecordType(EntityType.MARC_BIBLIOGRAPHIC)
      .withExistingRecordType(EntityType.INSTANCE)));
  private final MatchProfile matchProfileMarcBibToMarcBib =
    new MatchProfile().withMatchDetails(List.of(new MatchDetail()
      .withIncomingRecordType(EntityType.MARC_BIBLIOGRAPHIC)
      .withExistingRecordType(EntityType.MARC_BIBLIOGRAPHIC)));
  private final MappingProfile mappingProfileMarcBibToMarcBib = new MappingProfile()
    .withIncomingRecordType(EntityType.MARC_BIBLIOGRAPHIC)
    .withExistingRecordType(EntityType.MARC_BIBLIOGRAPHIC);
  private final JobProfile createAuthorityJobProfile = new JobProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create authority")
    .withDataType(JobProfile.DataType.MARC);
  private final ActionProfile createAuthorityActionProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create authority")
    .withAction(ActionProfile.Action.CREATE)
    .withFolioRecord(ActionProfile.FolioRecord.AUTHORITY);
  @Autowired
  private JobExecutionSourceChunkDao jobExecutionSourceChunkDao;
  @Autowired
  private JournalRecordDao journalRecordDao;

  @BeforeEach
  void setUp() {
    SpringContextUtil.autowireDependenciesFromFirstContext(this, vertx);
    WIRE_MOCK.stubFor(WireMock.get("/data-import-profiles/jobProfiles/" + JOB_PROFILE_ID + "?withRelations=false&")
      .willReturn(WireMock.ok().withBody(Json.encode(profiles.jobProfile.withId(JOB_PROFILE_ID)))));
    WIRE_MOCK.stubFor(WireMock.post("/source-storage/batch/verified-records")
      .willReturn(
        WireMock.ok().withBody(Json.encode(new JsonObject("{\"invalidMarcBibIds\" : [ \"111111\", \"222222\" ]}")))));
    WIRE_MOCK.stubFor(WireMock.get("/linking-rules/instance-authority")
      .willReturn(WireMock.ok().withBody(Json.encode(emptyList()))));
    WIRE_MOCK.stubFor(WireMock.get("/user-tenants?limit=1")
      .willReturn(WireMock.ok().withBody("{\"userTenants\":[]}")));
  }

  @DisplayName("should not fill in instance id and instance hrid when record contains999 field with instance id")
  @Test
  void shouldNotFillInInstanceIdAndInstanceHrid_whenRecordContains999FieldWithInstanceId() {
    // given
    ProducerRecord<String, String> producerRecord =
      prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC, RecordsMetadata.ContentType.MARC_RAW,
        RAW_RECORD_WITH_999_FF_FIELD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_ERROR);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(extractErrorMessage(eventPayload.getContext().get(ERROR))).isEqualTo(
      "A new Instance was not created because the incoming record already contained a 999ff$s or 999ff$i field");
    assertThat(new JsonObject(eventPayload.getContext().get(EntityType.MARC_BIBLIOGRAPHIC.value())).getString(
      "externalIdsHolder")).isNull();
    assertThat(eventPayload.getContext().get(INCOMING_RECORD_ID)).isNotNull();
  }

  @DisplayName("should parse and publish chunk with edifact record")
  @Test
  void shouldParseAndPublishChunkWithEdifactRecord() {
    // given
    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(profiles.createInvoiceProfileSnapshotWrapperResponse))));
    WIRE_MOCK.stubFor(get(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.ok().withBody(Json.encode(profiles.createInvoiceProfileSnapshotWrapperResponse))));
    ProducerRecord<String, String> producerRecord =
      prepareWithSpecifiedRecord(JobProfileInfo.DataType.EDIFACT, RecordsMetadata.ContentType.EDIFACT_RAW,
        TestResources.readString(RAW_EDIFACT_RECORD_PATH));

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_INCOMING_EDIFACT_RECORD_PARSED);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    JsonObject record = new JsonObject(eventPayload.getContext().get(EDIFACT_INVOICE.value()));
    assertThat(Record.RecordType.valueOf(record.getString("recordType"))).isEqualTo(EDIFACT);
    // journal records are saved in batches; one still pending after this job is cleared would fail the batch
    // it shares with the records of a later test
    awaitUntil(
      () -> journalRecordDao.getByJobExecutionId(getJobExecutionId(producerRecord), "action_type", "asc", TENANT_ID),
      journalRecords -> !journalRecords.isEmpty(), EVENT_TIMEOUT);
  }

  @DisplayName("should not observe values when event payload not parsed")
  @Test
  void shouldNotObserveValues_whenEventPayloadNotParsed() {
    // given
    ProducerRecord<String, String> producerRecord =
      prepareWithSpecifiedEventPayload(JobProfileInfo.DataType.MARC, "errorPayload");
    String jobExecutionId = getJobExecutionId(producerRecord);

    // when
    sendEvent(producerRecord);

    // then
    checkDiErrorEventsSent(jobExecutionId,
      "Failed to decode:Unrecognized token 'errorPayload': was expecting (JSON String, Number, Array, Object or token"
      + " 'null', 'true' or 'false')");
    checkEventWithTypeWasNotSend(jobExecutionId, DI_RAW_RECORDS_CHUNK_PARSED);
  }

  @DisplayName("should create error records when record not parsed")
  @Test
  void shouldCreateErrorRecords_whenRecordNotParsed() {
    // given
    ProducerRecord<String, String> producerRecord =
      prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC, RecordsMetadata.ContentType.MARC_RAW, "errorPayload");
    String jobExecutionId = getJobExecutionId(producerRecord);

    // when
    sendEvent(producerRecord);

    // then
    checkDiErrorEventsSent(jobExecutionId, "MarcException");
  }

  @DisplayName("should get unsupported profile exception simple profile")
  @Test
  void shouldGetUnsupportedProfileExceptionSimpleProfile() {
    // given
    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(marcBibUpdateUnsupportedSimpleJobProfileSnapshot()))));

    ProducerRecord<String, String> producerRecord = prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC,
      RecordsMetadata.ContentType.MARC_RAW, RAW_RECORD_WITH_999_FF_FIELD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_ERROR);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getContext().get(ERROR)).contains("Unsupported");
  }

  @DisplayName("should get unsupported profile exception")
  @Test
  void shouldGetUnsupportedProfileException() {
    // given
    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(marcBibUpdateUnsupportedJobProfileSnapshot()))));

    ProducerRecord<String, String> producerRecord = prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC,
      RecordsMetadata.ContentType.MARC_RAW, RAW_RECORD_WITH_999_FF_FIELD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_ERROR);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getContext().get(ERROR)).contains("Unsupported");
  }

  @DisplayName("should not observe values when job execution id not created")
  @Test
  void shouldNotObserveValues_whenJobExecutionIdNotCreated() {
    // given
    RawRecordsDto chunk = getChunk(RecordsMetadata.ContentType.MARC_RAW, RAW_RECORD_WITH_999_FF_FIELD);
    String jobExecutionId = UUID.randomUUID().toString();

    Event event = new Event().withId(UUID.randomUUID().toString()).withEventPayload(Json.encode(chunk));
    ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
      formatToKafkaTopicName(DI_RAW_RECORDS_CHUNK_READ.value()),
      "key",
      Json.encode(event)
    );

    producerRecord.headers().add(XOkapiHeaders.TENANT, TENANT_ID.getBytes(UTF_8));
    producerRecord.headers().add(XOkapiHeaders.URL, mockServerUrl().getBytes(UTF_8));
    producerRecord.headers().add(DataImportHeaders.JOB_EXECUTION_ID, jobExecutionId.getBytes(UTF_8));

    // when
    sendEvent(producerRecord);

    // then
    checkDiErrorEventsSent(jobExecutionId, "Couldn't find JobExecution with id");
    checkEventWithTypeWasNotSend(jobExecutionId, DI_RAW_RECORDS_CHUNK_PARSED);
  }

  @DisplayName("should not send any events for duplicates")
  @Test
  void shouldNotSendAnyEventsForDuplicates() {
    // given
    RawRecordsDto chunk = getChunk(RecordsMetadata.ContentType.MARC_RAW, CORRECT_RAW_RECORD);
    ProducerRecord<String, String> producerRecord =
      prepareWithSpecifiedEventPayload(JobProfileInfo.DataType.MARC, Json.encode(chunk));
    String jobExecutionId = getJobExecutionId(producerRecord);
    await(jobExecutionSourceChunkDao.save(new JobExecutionSourceChunk()
      .withId(chunk.getId())
      .withJobExecutionId(jobExecutionId)
      .withState(JobExecutionSourceChunk.State.IN_PROGRESS), TENANT_ID));

    // when
    sendEvent(producerRecord);

    // then
    awaitRawChunksConsumed();
    checkEventWithTypeWasNotSend(jobExecutionId, DI_RAW_RECORDS_CHUNK_PARSED);
    checkEventWithTypeWasNotSend(jobExecutionId, DI_ERROR);
  }

  @DisplayName("should not send DI error when receive duplicate event")
  @Test
  void shouldNotSendDiError_whenReceiveDuplicateEvent() {
    // given
    RawRecordsDto chunk = getChunk(RecordsMetadata.ContentType.MARC_RAW, CORRECT_RAW_RECORD);
    ProducerRecord<String, String> producerRecord =
      prepareWithSpecifiedEventPayload(JobProfileInfo.DataType.MARC, Json.encode(chunk));
    String jobExecutionId = getJobExecutionId(producerRecord);

    sendEvent(producerRecord);
    checkEventWithTypeSent(jobExecutionId, DI_INCOMING_MARC_BIB_RECORD_PARSED);
    // the consumer commits each record on its own: a duplicate finishing first would have its commit overwritten
    awaitRawChunksConsumed();

    // when
    sendEvent(producerRecord);

    // then
    awaitRawChunksConsumed();
    checkEventWithTypeWasNotSend(jobExecutionId, DI_ERROR);
  }

  @DisplayName(
    "should send event di marc for update received when profile snapshot contains update instance action profile")
  @Test
  void shouldSendEventDiMarcForUpdateReceived_whenProfileSnapshotContainsUpdateInstanceActionProfile() {
    // given
    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(updateInstanceJobProfileSnapshot()))));

    ProducerRecord<String, String> producerRecord = prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC,
      RecordsMetadata.ContentType.MARC_RAW, RAW_RECORD_WITH_999_FF_FIELD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_MARC_FOR_UPDATE_RECEIVED);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_MARC_FOR_UPDATE_RECEIVED.value());
    assertThat(eventPayload.getContext().get(EntityType.MARC_BIBLIOGRAPHIC.value())).isNotNull();
  }

  @DisplayName("should send DI error when job profile incompatible with marc record subtype")
  @Test
  void shouldSendDiError_whenJobProfileIncompatibleWithMarcRecordSubtype() {
    // given
    ProfileSnapshotWrapper createAuthorityJobProfileSnapshot = new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(JOB_PROFILE)
      .withContent(profiles.jobProfile)
      .withChildSnapshotWrappers(List.of(
        new ProfileSnapshotWrapper()
          .withContentType(ACTION_PROFILE)
          .withContent(createAuthorityActionProfile)));

    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(createAuthorityJobProfileSnapshot))));

    ProducerRecord<String, String> producerRecord = prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC,
      RecordsMetadata.ContentType.MARC_RAW, RAW_RECORD_WITH_999_FF_FIELD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_ERROR);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_ERROR.value());
    assertThat(eventPayload.getContext().get(INCOMING_RECORD_ID)).isNotNull();
    assertThat(eventPayload.getContext().get(ERROR)).isNotNull();
  }

  @DisplayName(
    "should send DI error with incompatible profile error when job profile incompatible and marc holding contains inv"
    + "alid004 field value")
  @Test
  void shouldSendDiErrorWithIncompatibleProfileError_whenJobProfileIncompatibleAndMarcHoldingHasInvalid004() {
    // given
    final String expectedError = "Chosen job profile '%s' does not support 'MARC_HOLDING' record type"
      .formatted(createAuthorityJobProfile.getName());

    stubAuthorityProfileAndInvalidMarcBibIds();

    ProducerRecord<String, String> producerRecord = prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC,
      RecordsMetadata.ContentType.MARC_RAW, RAW_MARC_HOLDINGS_RECORD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_ERROR);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_ERROR.value());
    assertThat(eventPayload.getContext().get(INCOMING_RECORD_ID)).isNotNull();
    assertThat(eventPayload.getContext().get(ERROR)).isEqualTo(expectedError);
  }

  @DisplayName("should send event di error when parsing failed for update scenarios")
  @Test
  void shouldSendEventDiError_whenParsingFailedForUpdateScenarios() {
    // given
    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(updateInstanceJobProfileSnapshot()))));

    ProducerRecord<String, String> producerRecord = prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC,
      RecordsMetadata.ContentType.MARC_RAW, INVALID_RECORD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_ERROR);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_ERROR.value());
    assertThat(eventPayload.getContext().get(INCOMING_RECORD_ID)).isNotNull();
  }

  @DisplayName("should send DI error when job profile snapshot has no child wrappers")
  @Test
  void shouldSendDiError_whenJobProfileSnapshotHasNoChildWrappers() {
    // given
    final String expectedError = String.format(
      "The '%s' job profile does not have any linked action or matching profiles",
      profiles.jobProfile.getName());
    ProfileSnapshotWrapper jobProfileWithoutChildWrappers = new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(JOB_PROFILE)
      .withContent(profiles.jobProfile)
      .withChildSnapshotWrappers(List.of());

    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(jobProfileWithoutChildWrappers))));

    ProducerRecord<String, String> producerRecord = prepareWithSpecifiedRecord(JobProfileInfo.DataType.MARC,
      RecordsMetadata.ContentType.MARC_RAW, CORRECT_RAW_RECORD);

    // when
    sendEvent(producerRecord);

    // then
    Event obtainedEvent = checkEventWithTypeSent(getJobExecutionId(producerRecord), DI_ERROR);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_ERROR.value());
    assertThat(eventPayload.getContext().get(ERROR)).isEqualTo(expectedError);
  }

  private ProducerRecord<String, String> prepareWithSpecifiedRecord(JobProfileInfo.DataType dataType,
                                                                    RecordsMetadata.ContentType contentType,
                                                                    String record) {
    RawRecordsDto chunk = getChunk(contentType, record);
    return prepareWithSpecifiedEventPayload(dataType, Json.encode(chunk));
  }

  private ProducerRecord<String, String> prepareWithSpecifiedEventPayload(JobProfileInfo.DataType dataType,
                                                                          String eventPayload) {
    String jobExecutionId = emulateJobExecutionIdRequest(dataType);

    Event event = new Event().withId(UUID.randomUUID().toString()).withEventPayload(eventPayload);
    ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
      formatToKafkaTopicName(DI_RAW_RECORDS_CHUNK_READ.value()),
      "key",
      Json.encode(event)
    );

    producerRecord.headers().add(XOkapiHeaders.TENANT, TENANT_ID.getBytes(UTF_8));
    producerRecord.headers().add(XOkapiHeaders.URL, mockServerUrl().getBytes(UTF_8));
    producerRecord.headers().add(DataImportHeaders.JOB_EXECUTION_ID, jobExecutionId.getBytes(UTF_8));

    return producerRecord;
  }

  private RawRecordsDto getChunk(RecordsMetadata.ContentType contentType, String record) {
    return new RawRecordsDto()
      .withId(UUID.randomUUID().toString())
      .withInitialRecords(List.of(new InitialRecord().withRecord(record).withOrder(0)))
      .withRecordsMetadata(new RecordsMetadata()
        .withContentType(contentType)
        .withCounter(1)
        .withLast(false)
        .withTotal(1));
  }

  private String emulateJobExecutionIdRequest(JobProfileInfo.DataType dataType) {
    InitJobExecutionsRsDto response = constructAndPostInitJobExecutionRqDto(1);
    List<JobExecution> createdJobExecutions = response.getJobExecutions();
    assertThat(createdJobExecutions).hasSize(1);
    JobExecution jobExecution = createdJobExecutions.getFirst();

    given()
      .body(new JobProfileInfo()
        .withName("Records name")
        .withId(JOB_PROFILE_ID)
        .withDataType(dataType))
      .when()
      .put(JOB_EXECUTION_PATH + jobExecution.getId() + JOB_PROFILE_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK);

    return jobExecution.getId();
  }

  private String getJobExecutionId(ProducerRecord<String, String> request) {
    return new String(request.headers().lastHeader(DataImportHeaders.JOB_EXECUTION_ID).value());
  }

  private Event checkEventWithTypeSent(String jobExecutionId, DataImportEventTypes eventType) {
    var observed = awaitEvents(formatToKafkaTopicName(eventType.value()), valueContains(jobExecutionId), 1);
    return Json.decodeValue(observed.getFirst().value(), Event.class);
  }

  private void checkEventWithTypeWasNotSend(String jobExecutionId, DataImportEventTypes eventType) {
    var topic = formatToKafkaTopicName(eventType.value());
    try (var collector = newEventCollector(topic)) {
      collector.assertNoEvent(topic, valueContains(jobExecutionId), NO_EVENT_PERIOD);
    }
  }

  /**
   * Waits until the raw chunk consumer has committed every chunk sent so far.
   */
  private void awaitRawChunksConsumed() {
    var partition = new TopicPartition(formatToKafkaTopicName(DI_RAW_RECORDS_CHUNK_READ.value()), 0);
    Map<String, Object> config = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    try (var admin = Admin.create(config)) {
      var endOffset = await(Future.fromCompletionStage(
        admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all().toCompletionStage()))
        .get(partition).offset();
      var groupId = await(Future.fromCompletionStage(admin.listGroups().all().toCompletionStage())).stream()
        .map(GroupListing::groupId)
        .filter(id -> id.contains("RawMarcChunkConsumersVerticle"))
        .findFirst()
        .orElseThrow();
      awaitUntil(
        () -> Future.fromCompletionStage(
          admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().toCompletionStage()),
        committed -> committed.get(partition) != null && committed.get(partition).offset() >= endOffset,
        EVENT_TIMEOUT);
    }
  }

  private void checkDiErrorEventsSent(String jobExecutionId, String errorMessage) {
    var observed = awaitEvents(formatToKafkaTopicName(DI_ERROR.value()), valueContains(jobExecutionId), 1);
    assertThat(observed)
      .singleElement()
      .extracting(consumerRecord -> Json.decodeValue(consumerRecord.value(), Event.class).getEventPayload())
      .extracting(payload -> Json.decodeValue(payload, DataImportEventPayload.class).getContext()
        .get(ERROR))
      .asString()
      .contains(errorMessage);
  }

  private String extractErrorMessage(String errorValue) {
    try {
      JsonObject errorAsJson = new JsonObject(errorValue);
      if (errorAsJson.containsKey("error")) {
        Object errorValueObj = errorAsJson.getValue("error");
        return errorValueObj instanceof String ? (String) errorValueObj : Json.encode(errorValueObj);
      }
      if (errorAsJson.containsKey("errors")) {
        Object errorsValueObj = errorAsJson.getValue("errors");
        return errorsValueObj instanceof String ? (String) errorsValueObj : Json.encode(errorsValueObj);
      }
    } catch (Exception ignored) {
      // Keep backward compatibility when ERROR context is a plain exception message.
    }
    return errorValue;
  }

  private ProfileSnapshotWrapper updateInstanceJobProfileSnapshot() {
    return new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(JOB_PROFILE)
      .withContent(profiles.jobProfile)
      .withChildSnapshotWrappers(List.of(
        new ProfileSnapshotWrapper()
          .withContentType(ACTION_PROFILE)
          .withContent(updateInstanceActionProfile)));
  }

  private ProfileSnapshotWrapper marcBibUpdateUnsupportedSimpleJobProfileSnapshot() {
    return new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(JOB_PROFILE)
      .withContent(profiles.jobProfile)
      .withChildSnapshotWrappers(List.of(
        new ProfileSnapshotWrapper().withContentType(MATCH_PROFILE).withContent(matchProfileMarcBibToInstance)
          .withChildSnapshotWrappers(List.of(
            new ProfileSnapshotWrapper().withContentType(ACTION_PROFILE)
              .withChildSnapshotWrappers(List.of(
                new ProfileSnapshotWrapper().withContentType(MAPPING_PROFILE)
                  .withContent(mappingProfileMarcBibToMarcBib))
              )))));
  }

  private ProfileSnapshotWrapper marcBibUpdateUnsupportedJobProfileSnapshot() {
    return new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(JOB_PROFILE)
      .withContent(profiles.jobProfile)
      .withChildSnapshotWrappers(List.of(
        new ProfileSnapshotWrapper().withContentType(MATCH_PROFILE).withContent(matchProfileMarcBibToMarcBib)
          .withChildSnapshotWrappers(List.of(
            new ProfileSnapshotWrapper().withContentType(MATCH_PROFILE).withContent(matchProfileMarcBibToInstance)
              .withChildSnapshotWrappers(List.of(
                new ProfileSnapshotWrapper().withContentType(ACTION_PROFILE)
                  .withChildSnapshotWrappers(List.of(
                    new ProfileSnapshotWrapper().withContentType(MAPPING_PROFILE)
                      .withContent(mappingProfileMarcBibToMarcBib))
                  )))))
      ));
  }

  private void stubAuthorityProfileAndInvalidMarcBibIds() {
    WIRE_MOCK.stubFor(WireMock.post("/source-storage/batch/verified-records")
      .willReturn(WireMock.ok().withBody(Json.encode(new JsonObject("{\"invalidMarcBibIds\": [ \"9928371\" ]}")))));
    WIRE_MOCK.stubFor(WireMock.get("/data-import-profiles/jobProfiles/" + JOB_PROFILE_ID + "?withRelations=false&")
      .willReturn(WireMock.ok().withBody(Json.encode(createAuthorityJobProfile.withId(JOB_PROFILE_ID)))));

    ProfileSnapshotWrapper createAuthorityJobProfileSnapshot = new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(JOB_PROFILE)
      .withContent(createAuthorityJobProfile)
      .withChildSnapshotWrappers(List.of(
        new ProfileSnapshotWrapper()
          .withContentType(ACTION_PROFILE)
          .withContent(createAuthorityActionProfile)));

    WIRE_MOCK.stubFor(post(new UrlPathPattern(new RegexPattern(PROFILE_SNAPSHOT_URL + "/.*"), true))
      .willReturn(WireMock.created().withBody(Json.encode(createAuthorityJobProfileSnapshot))));
  }
}
