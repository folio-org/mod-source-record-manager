package org.folio.services;

import static com.github.tomakehurst.wiremock.client.WireMock.created;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.onContext;
import static org.folio.rest.jaxrs.model.StatusDto.Status.PARSING_IN_PROGRESS;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.github.tomakehurst.wiremock.matching.RegexPattern;
import com.github.tomakehurst.wiremock.matching.UrlPathPattern;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxTestContext;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.Record;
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
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.JobProfileInfo.DataType;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.afterprocessing.FieldModificationServiceImpl;
import org.folio.services.afterprocessing.HrIdFieldServiceImpl;
import org.folio.services.journal.JournalUtil;
import org.folio.services.mappers.processor.MappingParametersProvider;
import org.folio.services.progress.JobExecutionProgressServiceImpl;
import org.folio.services.validation.JobProfileSnapshotValidationServiceImpl;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class EventDrivenChunkProcessingServiceImplIT extends AbstractIntegrationTest {

  private static final String CORRECT_RAW_RECORD =
    TestResources.readString("src/test/resources/records/marc/bib-journal-of-ecclesiastical-history.mrc");
  private static final String RAW_RECORD_RESULTING_IN_PARSING_ERROR =
    TestResources.readString("src/test/resources/records/marc/bib-parsing-error.mrc");
  private static final int CACHE_EXPIRATION_TIME = 3600;
  private static final int CACHE_MAX_SIZE = 20;
  private static final String RULES_PATH = "src/test/resources/org/folio/services/marc_bib_rules.json";

  private final InitJobExecutionsRqDto initJobExecutionsRqDto = new InitJobExecutionsRqDto()
    .withFiles(List.of(new File().withName("importBib1.bib")))
    .withSourceType(InitJobExecutionsRqDto.SourceType.FILES)
    .withUserId(OKAPI_USER_ID);

  private final RawRecordsDto rawRecordsDto = new RawRecordsDto()
    .withId(UUID.randomUUID().toString())
    .withRecordsMetadata(new RecordsMetadata()
      .withLast(false)
      .withCounter(15)
      .withTotal(15)
      .withContentType(RecordsMetadata.ContentType.MARC_RAW))
    .withInitialRecords(List.of(new InitialRecord().withRecord(CORRECT_RAW_RECORD)));

  @Captor
  private ArgumentCaptor<StatusDto> statusCaptor;
  @Captor
  private ArgumentCaptor<String> jobExecutionIdCaptor;

  /* The services under test register their own event bus codecs, so they get a Vert.x instance of their own. */
  private Vertx serviceVertx;
  private JobExecutionServiceImpl jobExecutionService;
  private JobExecutionProgressServiceImpl jobExecutionProgressService;
  private ChunkProcessingService chunkProcessingService;
  private MappingMetadataService mappingMetadataService;
  private JobProfileInfo jobProfileInfo;
  private ConnectionParams params;

  @BeforeEach
  void setUp() {
    serviceVertx = JournalUtil.registerCodecs(Vertx.vertx());
    var postgresClientFactory = new PostgresClientFactory(serviceVertx);
    var jobExecutionDao = new JobExecutionDaoImpl(postgresClientFactory);
    final var jobExecutionSourceChunkDao = new JobExecutionSourceChunkDaoImpl(postgresClientFactory);
    var rules = new JsonObject(TestResources.readString(RULES_PATH));
    var mappingRuleDao = mock(MappingRuleDaoImpl.class);
    lenient().when(mappingRuleDao.get(any(Record.RecordType.class), anyString()))
      .thenReturn(Future.succeededFuture(Optional.of(rules)));
    var mappingParametersProvider = mockMappingParametersProvider();
    var mappingRuleService =
      new MappingRuleServiceImpl(mappingRuleDao, new MappingRuleCache(mappingRuleDao, serviceVertx));
    final var marcRecordAnalyzer = new MarcRecordAnalyzer();

    jobExecutionService = spy(new JobExecutionServiceImpl(jobExecutionDao, kafkaConfig));
    jobExecutionProgressService = spy(new JobExecutionProgressServiceImpl(
      new JobExecutionProgressDaoImpl(postgresClientFactory), postgresClientFactory, jobExecutionDao, serviceVertx));
    mappingMetadataService = new MappingMetadataServiceImpl(mappingParametersProvider, mappingRuleService,
      new MappingRulesSnapshotDaoImpl(postgresClientFactory), new MappingParamsSnapshotDaoImpl(postgresClientFactory),
      CACHE_EXPIRATION_TIME, CACHE_MAX_SIZE);

    var changeEngineService = createChangeEngineService(postgresClientFactory, jobExecutionSourceChunkDao,
      marcRecordAnalyzer, mappingParametersProvider, mappingMetadataService);
    chunkProcessingService = new EventDrivenChunkProcessingServiceImpl(jobExecutionSourceChunkDao, jobExecutionService,
      changeEngineService, jobExecutionProgressService);

    prepareProfileAndStubs();
  }

  @AfterEach
  void tearDown() {
    await(serviceVertx.close());
  }

  @DisplayName("should process chunk of raw records")
  @Test
  void shouldProcessChunkOfRawRecords() {
    // given
    var jobExecution = await(createJobWithProfile());

    // when
    await(onContext(serviceVertx,
      () -> chunkProcessingService.processChunk(rawRecordsDto, jobExecution.getId(), false, params)));

    // then
    verify(jobExecutionService)
      .updateJobExecutionStatus(jobExecutionIdCaptor.capture(), statusCaptor.capture(), isA(ConnectionParams.class));
    verify(jobExecutionProgressService)
      .initializeJobExecutionProgress(anyString(), eq(rawRecordsDto.getRecordsMetadata().getTotal()), eq(TENANT_ID));
    assertThat(statusCaptor.getValue().getStatus()).isEqualTo(PARSING_IN_PROGRESS);
    var mappingMetadata = await(onContext(serviceVertx,
      () -> mappingMetadataService.getMappingMetadataDto(jobExecutionIdCaptor.getValue(), params)));
    assertThat(mappingMetadata.getJobExecutionId()).isEqualTo(jobExecutionIdCaptor.getValue());
  }

  @DisplayName("should return succeeded future when failed post snapshots to records storage")
  @Test
  void shouldReturnSucceededFuture_whenFailedPostSnapshotsToRecordsStorage() {
    // given
    WIRE_MOCK.stubFor(put(SNAPSHOT_SERVICE_URL).willReturn(serverError()));
    var jobExecution = await(createJobWithProfile());

    // when
    await(onContext(serviceVertx,
      () -> chunkProcessingService.processChunk(rawRecordsDto, jobExecution.getId(), false, params)));

    // then
    verify(jobExecutionService).updateJobExecutionStatus(anyString(), any(), isA(ConnectionParams.class));
    WIRE_MOCK.verify(1, postRequestedFor(urlEqualTo(SNAPSHOT_SERVICE_URL)));
  }

  @DisplayName("should process error raw record")
  @Test
  void shouldProcessErrorRawRecord() {
    // given
    var errorRecordsDto = chunkOf(RAW_RECORD_RESULTING_IN_PARSING_ERROR);
    var jobExecution = await(createJobWithProfile());

    // when
    await(onContext(serviceVertx,
      () -> chunkProcessingService.processChunk(errorRecordsDto, jobExecution.getId(), false, params)));

    // then
    verify(jobExecutionService).updateJobExecutionStatus(anyString(), statusCaptor.capture(),
      isA(ConnectionParams.class));
    assertThat(statusCaptor.getValue().getStatus()).isEqualTo(PARSING_IN_PROGRESS);
    WIRE_MOCK.verify(1, postRequestedFor(urlEqualTo(SNAPSHOT_SERVICE_URL)));
  }

  @DisplayName("should send events with successfully parsed records")
  @Test
  void shouldSendEventsWithSuccessfullyParsedRecords() {
    // given
    var mixedRecordsDto = chunkOf(CORRECT_RAW_RECORD, CORRECT_RAW_RECORD, RAW_RECORD_RESULTING_IN_PARSING_ERROR);
    var jobExecution = await(createJobWithProfile());

    // when
    await(onContext(serviceVertx,
      () -> chunkProcessingService.processChunk(mixedRecordsDto, jobExecution.getId(), false, params)));

    // then
    verify(jobExecutionService).updateJobExecutionStatus(anyString(), statusCaptor.capture(),
      isA(ConnectionParams.class));
    assertThat(statusCaptor.getValue().getStatus()).isEqualTo(PARSING_IN_PROGRESS);
    WIRE_MOCK.verify(1, postRequestedFor(urlPathEqualTo(SNAPSHOT_SERVICE_URL)));
  }

  @DisplayName("should mark job execution as error when failed post records to records storage")
  @Test
  void shouldMarkJobExecutionAsError_whenFailedPostRecordsToRecordsStorage(VertxTestContext context) {
    // given
    var lastRawRecordsDto = new RawRecordsDto()
      .withRecordsMetadata(new RecordsMetadata()
        .withLast(true)
        .withCounter(15)
        .withTotal(15)
        .withContentType(RecordsMetadata.ContentType.MARC_RAW))
      .withInitialRecords(rawRecordsDto.getInitialRecords());
    WIRE_MOCK.stubFor(post(SNAPSHOT_SERVICE_URL).willReturn(serverError()));

    // when
    var jobFuture = onContext(serviceVertx, () -> createJobWithProfile()
      .compose(
        jobExecution -> chunkProcessingService.processChunk(lastRawRecordsDto, jobExecution.getId(), false, params)
          .otherwise(true)
          .map(jobExecution))
      .compose(jobExecution -> jobExecutionService.getJobExecutionById(jobExecution.getId(), params.getTenantId())));

    // then
    jobFuture.onComplete(context.failing(cause -> context.verify(() -> {
      WIRE_MOCK.verify(1, postRequestedFor(urlEqualTo(SNAPSHOT_SERVICE_URL)));
      context.completeNow();
    })));
  }

  private Future<JobExecution> createJobWithProfile() {
    return onContext(serviceVertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
      .compose(response ->
        jobExecutionService.setJobProfileToJobExecution(response.getParentJobExecutionId(), jobProfileInfo, params)));
  }

  private RawRecordsDto chunkOf(String... rawRecords) {
    return new RawRecordsDto()
      .withRecordsMetadata(new RecordsMetadata()
        .withLast(false)
        .withCounter(1)
        .withContentType(RecordsMetadata.ContentType.MARC_RAW))
      .withInitialRecords(Stream.of(rawRecords).map(record -> new InitialRecord().withRecord(record)).toList());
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
    lenient().when(provider.get(anyString(), any(ConnectionParams.class)))
      .thenReturn(Future.succeededFuture(new MappingParameters()));
    return provider;
  }
}
