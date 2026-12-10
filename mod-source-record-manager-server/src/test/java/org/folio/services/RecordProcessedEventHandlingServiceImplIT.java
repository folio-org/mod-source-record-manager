package org.folio.services;

import static com.github.tomakehurst.wiremock.client.WireMock.created;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.putRequestedFor;
import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.awaitUntil;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.onContext;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_COMPLETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_AUTHORITY_RECORD_UPDATED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.COMMITTED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.ERROR;
import static org.folio.rest.jaxrs.model.JobExecution.Status.PARSING_IN_PROGRESS;
import static org.folio.rest.jaxrs.model.JobExecution.UiStatus.RUNNING_COMPLETE;
import static org.folio.services.RecordProcessedEventHandlingServiceImpl.ERRORS_KEY;
import static org.folio.services.progress.JobExecutionProgressUtil.registerCodecs;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.tomakehurst.wiremock.matching.RegexPattern;
import com.github.tomakehurst.wiremock.matching.RequestPatternBuilder;
import com.github.tomakehurst.wiremock.matching.UrlPathPattern;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.folio.DataImportEventPayload;
import org.folio.dao.IncomingRecordDaoImpl;
import org.folio.dao.JobExecutionDaoImpl;
import org.folio.dao.JobExecutionProgressDaoImpl;
import org.folio.dao.JobExecutionSourceChunkDao;
import org.folio.dao.JobExecutionSourceChunkDaoImpl;
import org.folio.dao.MappingParamsSnapshotDaoImpl;
import org.folio.dao.MappingRuleDaoImpl;
import org.folio.dao.MappingRulesSnapshotDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.dataimport.util.marc.MarcRecordAnalyzer;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionProgress;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.JobProfileInfo.DataType;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.services.afterprocessing.FieldModificationServiceImpl;
import org.folio.services.afterprocessing.HrIdFieldServiceImpl;
import org.folio.services.journal.JournalUtil;
import org.folio.services.mappers.processor.MappingParametersProvider;
import org.folio.services.progress.JobExecutionProgressServiceImpl;
import org.folio.services.validation.JobProfileSnapshotValidationServiceImpl;
import org.folio.support.AbstractIntegrationTest;
import org.folio.verticle.JobExecutionProgressVerticle;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class RecordProcessedEventHandlingServiceImplIT extends AbstractIntegrationTest {

  private static final String CORRECT_RAW_RECORD =
    TestResources.readString("src/test/resources/records/marc/bib-journal-of-ecclesiastical-history.mrc");
  private static final int CACHE_EXPIRATION_TIME = 3600;
  private static final int CACHE_MAX_SIZE = 20;
  private static final long QUIET_PERIOD_MS = 500;

  private final InitJobExecutionsRqDto initJobExecutionsRqDto = new InitJobExecutionsRqDto()
    .withFiles(List.of(new File().withName("importBib1.bib")))
    .withSourceType(InitJobExecutionsRqDto.SourceType.FILES)
    .withUserId(OKAPI_USER_ID);

  /* A progress verticle bound to the services under test needs a Vert.x instance of its own. */
  private Vertx serviceVertx;
  private JobExecutionServiceImpl jobExecutionService;
  private JobExecutionProgressServiceImpl jobExecutionProgressService;
  private ChunkProcessingService chunkProcessingService;
  private RecordProcessedEventHandlingServiceImpl recordProcessedEventHandlingService;
  private JobProfileInfo jobProfileInfo;
  private ConnectionParams params;

  @BeforeEach
  void setUp() {
    serviceVertx = JournalUtil.registerCodecs(Vertx.vertx());
    registerCodecs(serviceVertx);
    var postgresClientFactory = new PostgresClientFactory(serviceVertx);
    var jobExecutionDao = new JobExecutionDaoImpl(postgresClientFactory);
    final var jobExecutionSourceChunkDao = new JobExecutionSourceChunkDaoImpl(postgresClientFactory);
    var jobExecutionProgressDao = new JobExecutionProgressDaoImpl(postgresClientFactory);
    var mappingRuleDao = new MappingRuleDaoImpl(postgresClientFactory);
    final var mappingRuleService =
      new MappingRuleServiceImpl(mappingRuleDao, new MappingRuleCache(mappingRuleDao, serviceVertx));
    final var mappingParametersProvider = mockMappingParametersProvider();
    final var marcRecordAnalyzer = new MarcRecordAnalyzer();

    createJobExecutionServices(jobExecutionDao, jobExecutionProgressDao, postgresClientFactory);
    var mappingMetadataService = new MappingMetadataServiceImpl(mappingParametersProvider, mappingRuleService,
      new MappingRulesSnapshotDaoImpl(postgresClientFactory), new MappingParamsSnapshotDaoImpl(postgresClientFactory),
      CACHE_EXPIRATION_TIME, CACHE_MAX_SIZE);
    var changeEngineService = createChangeEngineService(postgresClientFactory, jobExecutionSourceChunkDao,
      marcRecordAnalyzer, mappingParametersProvider, mappingMetadataService);
    chunkProcessingService = new EventDrivenChunkProcessingServiceImpl(jobExecutionSourceChunkDao, jobExecutionService,
      changeEngineService, jobExecutionProgressService);
    recordProcessedEventHandlingService =
      new RecordProcessedEventHandlingServiceImpl(jobExecutionProgressService, jobExecutionService);

    prepareProfileAndStubs();
  }

  @AfterEach
  void tearDown() {
    await(serviceVertx.close());
  }

  @DisplayName("should increment currently succeeded when completed event is handled")
  @Test
  void shouldIncrementCurrentlySucceeded_whenCompletedEventHandled() {
    // given
    var chunk = chunk(1, 15, false);
    var jobExecutionId = createJobAndProcess(chunk);

    // when
    handle(payload(DI_COMPLETED, jobExecutionId, Map.of(ERRORS_KEY, "[]")));

    // then
    assertProgress(awaitProcessedRecord(jobExecutionId), 1, 0, 15);
  }

  @DisplayName("should increment currently failed when error event is handled")
  @Test
  void shouldIncrementCurrentlyFailed_whenErrorEventHandled() {
    // given
    var jobExecutionId = createJobAndProcess(chunk(1, 15, false));

    // when
    handle(payload(DI_ERROR, jobExecutionId, Map.of()));

    // then
    assertProgress(awaitProcessedRecord(jobExecutionId), 0, 1, 15);
    assertThat(findJobExecution(jobExecutionId).getStatus()).isEqualTo(PARSING_IN_PROGRESS);
  }

  @DisplayName("should mark job execution as committed when all records are successfully processed")
  @Test
  void shouldMarkJobExecutionAsCommitted_whenAllRecordsSuccessfullyProcessed() {
    // given
    var jobExecutionId = createJobAndProcess(chunk(1, 1, false));

    // when
    handle(payload(DI_COMPLETED, jobExecutionId, Map.of()));
    awaitJobCompleted(jobExecutionId);

    // then
    assertProgress(awaitProcessedRecord(jobExecutionId), 1, 0, 1);
    assertCompleted(findJobExecution(jobExecutionId), COMMITTED, RUNNING_COMPLETE, 1);
  }

  @DisplayName("should mark job execution as error when error event is handled and all records are processed")
  @Test
  void shouldMarkJobExecutionAsError_whenErrorEventHandledAndAllRecordsProcessed() {
    // given
    var jobExecutionId = createJobAndProcess(chunk(2, 2, true));

    // when
    handle(payload(DI_ERROR, jobExecutionId, Map.of()));
    handle(payload(DI_SRS_MARC_AUTHORITY_RECORD_UPDATED, jobExecutionId, Map.of()));
    handle(payload(DI_COMPLETED, jobExecutionId, Map.of()));
    awaitSettled(jobExecutionId, 2);

    // then
    assertCompleted(findJobExecution(jobExecutionId), ERROR, JobExecution.UiStatus.ERROR, 2);
    WIRE_MOCK.verify(2, snapshotUpdate());
  }

  @DisplayName("should mark job execution as committed when extra event is received")
  @Test
  void shouldMarkJobExecutionAsCommitted_whenExtraEventReceived() {
    // given
    var jobExecutionId = createJobAndProcess(chunk(1, 1, true));

    // when
    handle(payload(DI_COMPLETED, jobExecutionId, Map.of()));
    handle(payload(DI_COMPLETED, jobExecutionId, Map.of()));
    awaitSettled(jobExecutionId, 2);

    // then
    assertCompleted(findJobExecution(jobExecutionId), COMMITTED, RUNNING_COMPLETE, 1);
    WIRE_MOCK.verify(2, snapshotUpdate());
  }

  @DisplayName("should return false when other data import event is handled")
  @Test
  void shouldReturnFalse_whenOtherDataImportEventHandled() {
    // given
    var jobExecutionId = await(createJobWithProfile()).getId();

    // when
    var handled = handle(payload(DI_SRS_MARC_AUTHORITY_RECORD_UPDATED, jobExecutionId, Map.of()));

    // then
    assertThat(handled).isFalse();
  }

  @DisplayName("should increment currently failed when completed event contains multiple errors")
  @Test
  void shouldIncrementCurrentlyFailed_whenCompletedEventHasMultipleErrors() {
    // given
    var jobExecutionId = createJobAndProcess(chunk(1, 15, false));
    var errors = new JsonArray().add(new JsonObject().put("id", "123").put("error", "Error message!"));

    // when
    handle(payload(DI_COMPLETED, jobExecutionId, Map.of(ERRORS_KEY, errors.encode())));

    // then
    assertProgress(awaitProcessedRecord(jobExecutionId), 0, 1, 15);
    assertThat(findJobExecution(jobExecutionId).getStatus()).isEqualTo(PARSING_IN_PROGRESS);
  }

  private Future<JobExecution> createJobWithProfile() {
    return onContext(serviceVertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
      .compose(response ->
        jobExecutionService.setJobProfileToJobExecution(response.getParentJobExecutionId(), jobProfileInfo, params)));
  }

  private String createJobAndProcess(RawRecordsDto chunk) {
    var jobExecutionId = await(createJobWithProfile()).getId();
    await(onContext(serviceVertx, () -> chunkProcessingService.processChunk(chunk, jobExecutionId, false, params)));
    return jobExecutionId;
  }

  private RawRecordsDto chunk(int counter, int total, boolean last) {
    return new RawRecordsDto()
      .withId(UUID.randomUUID().toString())
      .withRecordsMetadata(new RecordsMetadata()
        .withLast(last)
        .withCounter(counter)
        .withTotal(total)
        .withContentType(RecordsMetadata.ContentType.MARC_RAW))
      .withInitialRecords(List.of(new InitialRecord().withRecord(CORRECT_RAW_RECORD)));
  }

  private DataImportEventPayload payload(DataImportEventTypes eventType, String jobExecutionId,
                                         Map<String, String> context) {
    return new DataImportEventPayload()
      .withEventType(eventType.value())
      .withJobExecutionId(jobExecutionId)
      .withContext(new HashMap<>(context));
  }

  private boolean handle(DataImportEventPayload payload) {
    return await(
      onContext(serviceVertx, () -> recordProcessedEventHandlingService.handle(Json.encode(payload), params)));
  }

  /* Progress is saved in time windows by the verticle, which completes the job afterwards. */
  private void awaitJobCompleted(String jobExecutionId) {
    awaitUntil(() -> jobExecutionService.getJobExecutionById(jobExecutionId, TENANT_ID),
      jobExecution -> jobExecution.orElseThrow().getCompletedDate() != null, EVENT_TIMEOUT);
  }

  /*
   * Waits for all events to be counted and the job to be completed in the database and in the storage.
   * The quiet period afterwards lets an unexpected further snapshot update show up.
   */
  private void awaitSettled(String jobExecutionId, int processed) {
    awaitUntil(() -> jobExecutionProgressService.getByJobExecutionId(jobExecutionId, TENANT_ID),
      progress -> progress.getCurrentlySucceeded() + progress.getCurrentlyFailed() == processed, EVENT_TIMEOUT);
    awaitJobCompleted(jobExecutionId);
    awaitUntil(() -> Future.succeededFuture(WIRE_MOCK.findAll(snapshotUpdate()).size()),
      updates -> updates >= 2, EVENT_TIMEOUT);
    await(serviceVertx.timer(QUIET_PERIOD_MS));
  }

  private RequestPatternBuilder snapshotUpdate() {
    return putRequestedFor(new UrlPathPattern(new RegexPattern(SNAPSHOT_SERVICE_URL + "/.*"), true));
  }

  private JobExecutionProgress awaitProcessedRecord(String jobExecutionId) {
    return awaitUntil(() -> jobExecutionProgressService.getByJobExecutionId(jobExecutionId, TENANT_ID),
      progress -> progress.getCurrentlySucceeded() + progress.getCurrentlyFailed() > 0, EVENT_TIMEOUT);
  }

  private JobExecution findJobExecution(String jobExecutionId) {
    return await(jobExecutionService.getJobExecutionById(jobExecutionId, TENANT_ID)).orElseThrow();
  }

  private void assertProgress(JobExecutionProgress progress, int succeeded, int failed, int total) {
    assertThat(progress.getCurrentlySucceeded()).isEqualTo(succeeded);
    assertThat(progress.getCurrentlyFailed()).isEqualTo(failed);
    assertThat(progress.getTotal()).isEqualTo(total);
  }

  private void assertCompleted(JobExecution jobExecution, JobExecution.Status status, JobExecution.UiStatus uiStatus,
                               int total) {
    assertThat(jobExecution.getStatus()).isEqualTo(status);
    assertThat(jobExecution.getUiStatus()).isEqualTo(uiStatus);
    assertThat(jobExecution.getProgress().getTotal()).isEqualTo(total);
    assertThat(jobExecution.getStartedDate()).isNotNull();
    assertThat(jobExecution.getCompletedDate()).isNotNull();
  }

  private ChangeEngineService createChangeEngineService(PostgresClientFactory postgresClientFactory,
                                                        JobExecutionSourceChunkDao jobExecutionSourceChunkDao,
                                                        MarcRecordAnalyzer marcRecordAnalyzer,
                                                        MappingParametersProvider mappingParametersProvider,
                                                        MappingMetadataService mappingMetadataService) {
    var recordsPublishingService = new RecordsPublishingServiceImpl(jobExecutionService,
      new DataImportPayloadContextBuilderImpl(marcRecordAnalyzer), kafkaConfig, emptyList());
    var keyGenerator = new DistributionKeyGenerator(10);
    var changeEngineService = new ChangeEngineServiceImpl(jobExecutionSourceChunkDao, jobExecutionService,
      marcRecordAnalyzer, new HrIdFieldServiceImpl(), recordsPublishingService, mappingMetadataService,
      new JobProfileSnapshotValidationServiceImpl(), kafkaConfig,
      new FieldModificationServiceImpl(mappingParametersProvider),
      new IncomingRecordServiceImpl(new IncomingRecordDaoImpl(postgresClientFactory)),
      new MarcHoldingsVerifier(new ConsortiumDataCache(serviceVertx), kafkaConfig, keyGenerator, 100),
      keyGenerator, new JobExecutionStatusCache(), serviceVertx);
    ReflectionTestUtils.setField(changeEngineService, "thresholdChunkSize", 100);
    ReflectionTestUtils.setField(recordsPublishingService, "maxDistributionNum", 100);
    return changeEngineService;
  }

  private void prepareProfileAndStubs() {
    jobProfileInfo = new JobProfileInfo()
      .withName("MARC records")
      .withId(profiles.jobProfile.getId())
      .withDataType(DataType.MARC);
    params = new ConnectionParams(Map.of(XOkapiHeaders.URL, mockServerUrl(), XOkapiHeaders.TENANT, TENANT_ID,
      XOkapiHeaders.TOKEN, TOKEN));

    WIRE_MOCK.stubFor(post(RECORDS_SERVICE_URL)
      .willReturn(created().withBody("{{{request.body}}}").withTransformers("response-template")));
    WIRE_MOCK.stubFor(get(new UrlPathPattern(new RegexPattern("/data-import-profiles/jobProfiles/.*"), true))
      .willReturn(ok().withBody(JsonObject.mapFrom(profiles.jobProfile).encode())));
  }

  private static MappingParametersProvider mockMappingParametersProvider() {
    var provider = mock(MappingParametersProvider.class);
    when(provider.get(anyString(), any(ConnectionParams.class)))
      .thenReturn(Future.succeededFuture(new MappingParameters()));
    return provider;
  }

  private void createJobExecutionServices(JobExecutionDaoImpl jobExecutionDao,
                                          JobExecutionProgressDaoImpl jobExecutionProgressDao,
                                          PostgresClientFactory postgresClientFactory) {
    jobExecutionService = new JobExecutionServiceImpl(jobExecutionDao, kafkaConfig);
    jobExecutionProgressService = new JobExecutionProgressServiceImpl(jobExecutionProgressDao, postgresClientFactory,
      jobExecutionDao, serviceVertx);
    await(serviceVertx.deployVerticle(
      new JobExecutionProgressVerticle(jobExecutionProgressDao, jobExecutionService, kafkaConfig)));
  }
}
