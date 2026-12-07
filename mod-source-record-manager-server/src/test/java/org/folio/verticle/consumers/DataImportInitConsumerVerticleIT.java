package org.folio.verticle.consumers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.onContext;
import static org.folio.kafka.KafkaTopicNameHelper.getDefaultNameSpace;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INITIALIZATION_STARTED;
import static org.folio.services.mappers.processor.MappingParametersProviderTest.SYSTEM_USER_ENABLED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.junit5.VertxTestContext;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.folio.dao.JobExecutionDaoImpl;
import org.folio.dao.JobExecutionProgressDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.DataImportInitConfig;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionProgress;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.JobExecutionServiceImpl;
import org.folio.services.progress.JobExecutionProgressServiceImpl;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DataImportInitConsumerVerticleIT extends AbstractIntegrationTest {
  private static final Integer TOTAL_RECORDS = 10;
  private static final String DEFAULT_NAMESPACE = "folio";

  private final InitJobExecutionsRqDto initJobExecutionsRqDto = new InitJobExecutionsRqDto()
    .withFiles(List.of(new File().withName("importBib1.bib")))
    .withSourceType(InitJobExecutionsRqDto.SourceType.FILES)
    .withUserId(OKAPI_USER_ID);

  private ConnectionParams params;
  private String jobExecutionId;
  private JobExecutionProgressServiceImpl jobExecutionProgressService;
  private JobExecutionServiceImpl jobExecutionService;
  private DataImportInitKafkaHandler initKafkaHandler;

  @BeforeEach
  void setUp() {
    var postgresClientFactory = new PostgresClientFactory(vertx);
    var jobExecutionDao = new JobExecutionDaoImpl(postgresClientFactory);
    jobExecutionService = spy(new JobExecutionServiceImpl(jobExecutionDao, kafkaConfig));
    jobExecutionProgressService = spy(new JobExecutionProgressServiceImpl(
      new JobExecutionProgressDaoImpl(postgresClientFactory), postgresClientFactory, jobExecutionDao, vertx));
    initKafkaHandler = new DataImportInitKafkaHandler(jobExecutionProgressService, jobExecutionService);
    params = new ConnectionParams(Map.of(XOkapiHeaders.URL, mockServerUrl(), XOkapiHeaders.TENANT, TENANT_ID,
      XOkapiHeaders.TOKEN, TOKEN));
  }

  @AfterEach
  void tearDown() {
    System.clearProperty(SYSTEM_USER_ENABLED);
  }

  @DisplayName("should change status from file uploaded to parsing in progress")
  @Test
  void shouldChangeStatusFromFileUploadedToParsingInProgress(VertxTestContext context) {
    // progress is not initialized yet and the status is FILE_UPLOADED,
    // so the init handler initializes progress and changes the status to PARSING_IN_PROGRESS

    // given
    var handled = prepareJobWithStatus(StatusDto.Status.FILE_UPLOADED);

    // when & then
    handled.compose(v -> loadJobState())
      .onComplete(context.succeeding(state -> context.verify(() -> {
        verify(jobExecutionService, never())
          .updateJobExecutionStatus(any(), any(), argThat(p -> StringUtils.isEmpty(p.getToken())));
        verify(jobExecutionService, times(2))
          .updateJobExecutionStatus(any(), any(), argThat(p -> StringUtils.isNotEmpty(p.getToken())));
        assertJobState(state, JobExecution.Status.PARSING_IN_PROGRESS);
        context.completeNow();
      })));
  }

  @DisplayName("should change status from file uploaded to parsing in progress when system user enabled")
  @Test
  void shouldChangeStatusFromFileUploadedToParsingInProgress_whenSystemUserEnabled(VertxTestContext context) {
    // progress is not initialized yet and the status is FILE_UPLOADED,
    // so the init handler initializes progress and changes the status to PARSING_IN_PROGRESS

    // given
    System.setProperty(SYSTEM_USER_ENABLED, "false");
    var handled = prepareJobWithStatus(StatusDto.Status.FILE_UPLOADED);

    // when & then
    handled.compose(v -> loadJobState())
      .onComplete(context.succeeding(state -> context.verify(() -> {
        verify(jobExecutionService)
          .updateJobExecutionStatus(any(), any(), argThat(p -> StringUtils.isEmpty(p.getToken())));
        verify(jobExecutionService, times(1))
          .updateJobExecutionStatus(any(), any(), argThat(p -> StringUtils.isNotEmpty(p.getToken())));
        assertJobState(state, JobExecution.Status.PARSING_IN_PROGRESS);
        context.completeNow();
      })));
  }

  @DisplayName("should change status and not break anything when progress already initialized")
  @Test
  void shouldChangeStatusAndNotBreakAnything_whenProgressAlreadyInitialized(VertxTestContext context) {
    // progress is initialized but the status is not changed yet,
    // so the init handler reuses the progress and changes the status to PARSING_IN_PROGRESS

    // given
    var handled = initializeProgressAndPrepareJobWithStatus(StatusDto.Status.FILE_UPLOADED);

    // when & then
    handled.compose(v -> loadJobState())
      .onComplete(context.succeeding(state -> context.verify(() -> {
        assertJobState(state, JobExecution.Status.PARSING_IN_PROGRESS);
        context.completeNow();
      })));
  }

  @DisplayName("should not change status from committed to parsing in progress")
  @Test
  void shouldNotChangeStatusFromCommittedToParsingInProgress(VertxTestContext context) {
    // the job is already committed, e.g. when the raw MARC chunk consumer was quicker;
    // the init handler only changes the status from FILE_UPLOADED

    // given
    var handled = initializeProgressAndPrepareJobWithStatus(StatusDto.Status.COMMITTED);

    // when & then
    handled.compose(v -> loadJobState())
      .onComplete(context.succeeding(state -> context.verify(() -> {
        assertJobState(state, JobExecution.Status.COMMITTED);
        context.completeNow();
      })));
  }

  @DisplayName("should be idempotent when status already in progress")
  @Test
  void shouldBeIdempotent_whenStatusAlreadyInProgress(VertxTestContext context) {
    // the raw MARC chunk consumer is already processing;
    // the init handler only changes the status from FILE_UPLOADED

    // given
    var handled = initializeProgressAndPrepareJobWithStatus(StatusDto.Status.PARSING_IN_PROGRESS);

    // when & then
    handled.compose(v -> loadJobState())
      .onComplete(context.succeeding(state -> context.verify(() -> {
        assertJobState(state, JobExecution.Status.PARSING_IN_PROGRESS);
        context.completeNow();
      })));
  }

  private Future<String> prepareJobWithStatus(StatusDto.Status status) {
    return onContext(vertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
      .compose(rsDto -> jobExecutionService.updateJobExecutionStatus(rsDto.getParentJobExecutionId(),
          new StatusDto().withStatus(status), params)
        .compose(jobExecution -> {
          this.jobExecutionId = jobExecution.getId();
          return initKafkaHandler.handle(buildKafkaConsumerRecord(jobExecution.getId()));
        })));
  }

  private Future<String> initializeProgressAndPrepareJobWithStatus(StatusDto.Status status) {
    return onContext(vertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
      .compose(rsDto -> jobExecutionService.updateJobExecutionStatus(rsDto.getParentJobExecutionId(),
          new StatusDto().withStatus(status), params)
        .compose(jobExecution -> jobExecutionProgressService.initializeJobExecutionProgress(jobExecution.getId(),
            TOTAL_RECORDS, TENANT_ID)
          .compose(progress -> {
            this.jobExecutionId = progress.getJobExecutionId();
            return initKafkaHandler.handle(buildKafkaConsumerRecord(progress.getJobExecutionId()));
          }))));
  }

  private Future<JobState> loadJobState() {
    return jobExecutionProgressService.getByJobExecutionId(jobExecutionId, TENANT_ID)
      .compose(progress -> jobExecutionService.getJobExecutionById(jobExecutionId, TENANT_ID)
        .map(jobExecution -> new JobState(progress, jobExecution)));
  }

  private void assertJobState(JobState state, JobExecution.Status expectedStatus) {
    assertThat(state.progress().getJobExecutionId()).isEqualTo(jobExecutionId);
    assertThat(state.progress().getTotal()).isEqualTo(TOTAL_RECORDS);
    assertThat(state.jobExecution()).hasValueSatisfying(
      jobExecution -> assertThat(jobExecution.getStatus()).isEqualTo(expectedStatus));
  }

  private KafkaConsumerRecord<String, String> buildKafkaConsumerRecord(String jobExecutionId) {
    DataImportInitConfig initConfig = new DataImportInitConfig();
    initConfig.setJobExecutionId(jobExecutionId);
    initConfig.setTotalRecords(TOTAL_RECORDS);

    String topic = KafkaTopicNameHelper.formatTopicName(DEFAULT_NAMESPACE, getDefaultNameSpace(), TENANT_ID,
      DI_INITIALIZATION_STARTED.value());
    Event event = new Event().withEventPayload(Json.encode(initConfig));
    ConsumerRecord<String, String> consumerRecord = buildConsumerRecord(topic, event);
    return new KafkaConsumerRecordImpl<>(consumerRecord);
  }

  private record JobState(JobExecutionProgress progress, Optional<JobExecution> jobExecution) { }
}
