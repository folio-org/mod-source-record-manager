package org.folio.verticle.consumers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.services.mappers.processor.MappingParametersProviderTest.SYSTEM_USER_ENABLED;
import static org.folio.verticle.VerticleTestSupport.eventWithPayload;
import static org.folio.verticle.VerticleTestSupport.randomJobExecutionIdHeader;
import static org.folio.verticle.VerticleTestSupport.tenantHeader;
import static org.folio.verticle.VerticleTestSupport.toKafkaValue;
import static org.folio.verticle.VerticleTestSupport.tokenHeader;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import io.vertx.core.Future;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.services.ChunkProcessingService;
import org.folio.services.JobExecutionService;
import org.folio.services.RecordsPublishingService;
import org.folio.services.flowcontrol.RawRecordsFlowControlService;
import org.folio.verticle.consumers.util.JobExecutionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class RawMarcChunksKafkaHandlerTest {
  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";

  @Mock
  private RecordsPublishingService recordsPublishingService;
  @Mock
  private KafkaConsumerRecord<String, byte[]> kafkaRecord;
  @Mock
  private ChunkProcessingService eventDrivenChunkProcessingService;
  @Mock
  private RawRecordsFlowControlService flowControlService;
  @Mock
  private JobExecutionService jobExecutionService;

  @InjectMocks
  private RawMarcChunksKafkaHandler rawMarcChunksKafkaHandler;

  @AfterEach
  void tearDown() {
    JobExecutionUtils.clearCache();
    System.clearProperty(SYSTEM_USER_ENABLED);
  }

  @Test
  @DisplayName("should not handle event and should fetch next chunks when job execution was cancelled")
  void shouldNotHandleEvent_whenJobExecutionWasCancelled() {
    // given
    when(kafkaRecord.headers()).thenReturn(List.of(tenantHeader(TENANT_ID)));
    stubJobExecution(new JobExecution().withStatus(JobExecution.Status.CANCELLED));

    // when
    Future<String> future = rawMarcChunksKafkaHandler.handle(kafkaRecord);

    // then
    verifyNoRecordsPublished();
    verify(flowControlService).triggerNextChunksFetch(TENANT_ID);
    assertThat(future.succeeded()).isTrue();
  }

  @Test
  @DisplayName("should process chunk with token when job execution is in progress")
  void shouldProcessChunkWithToken_whenJobExecutionIsInProgress() {
    // given
    stubChunkForProcessing();

    // when
    Future<String> future = rawMarcChunksKafkaHandler.handle(kafkaRecord);

    // then
    verifyNoRecordsPublished();
    verify(eventDrivenChunkProcessingService).processChunk(any(), any(),
      argThat(params -> StringUtils.isNotEmpty(params.getToken())));
    assertThat(future.succeeded()).isTrue();
  }

  @Test
  @DisplayName("should process chunk with empty token when system user is disabled")
  void shouldProcessChunkWithEmptyToken_whenSystemUserIsDisabled() {
    // given
    System.setProperty(SYSTEM_USER_ENABLED, "false");
    stubChunkForProcessing();

    // when
    final Future<String> future = rawMarcChunksKafkaHandler.handle(kafkaRecord);

    // then
    verifyNoRecordsPublished();
    verify(eventDrivenChunkProcessingService).processChunk(any(), any(),
      argThat(params -> StringUtils.isEmpty(params.getToken())));
    assertThat(future.succeeded()).isTrue();
  }

  @Test
  @DisplayName("should not handle event when incorrect job profile was picked for the uploaded file")
  void shouldNotHandleEvent_whenErrorStatusIsCachedForJobExecution() {
    // given
    var jobExecutionId = UUID.randomUUID().toString();
    when(kafkaRecord.headers()).thenReturn(List.of(tenantHeader(TENANT_ID)));
    stubJobExecution(new JobExecution().withId(jobExecutionId).withStatus(JobExecution.Status.PARSING_IN_PROGRESS));
    // error status is cached when incorrect job profile is selected for the uploaded file
    JobExecutionUtils.CACHE.put(jobExecutionId, JobExecution.Status.ERROR);

    // when
    Future<String> future = rawMarcChunksKafkaHandler.handle(kafkaRecord);

    // then
    verifyNoRecordsPublished();
    assertThat(future.succeeded()).isTrue();
  }

  private void stubJobExecution(JobExecution jobExecution) {
    when(jobExecutionService.getJobExecutionById(any(), any()))
      .thenReturn(Future.succeededFuture(Optional.of(jobExecution)));
  }

  private void stubChunkForProcessing() {
    RawRecordsDto rawRecordsDto = new RawRecordsDto()
      .withInitialRecords(Lists.newArrayList(new InitialRecord()))
      .withRecordsMetadata(new RecordsMetadata().withContentType(RecordsMetadata.ContentType.MARC_JSON).withLast(true));
    when(kafkaRecord.value()).thenReturn(toKafkaValue(eventWithPayload(rawRecordsDto)));
    when(kafkaRecord.headers())
      .thenReturn(List.of(tenantHeader(TENANT_ID), tokenHeader(TOKEN), randomJobExecutionIdHeader()));
    stubJobExecution(new JobExecution().withStatus(JobExecution.Status.PARSING_IN_PROGRESS));
    when(eventDrivenChunkProcessingService.processChunk(any(), any(), any())).thenReturn(Future.succeededFuture(true));
  }

  private void verifyNoRecordsPublished() {
    verify(recordsPublishingService, never()).sendEventsWithRecords(anyList(), anyString(), any(ConnectionParams.class),
      anyString(), any());
  }
}
