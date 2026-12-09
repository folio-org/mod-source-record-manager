package org.folio.verticle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.awaitUntil;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_JOB_COMPLETED;
import static org.folio.services.progress.JobExecutionProgressUtil.getBatchJobProgressProducer;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.MessageProducer;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.folio.dao.JobExecutionProgressDao;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionDto;
import org.folio.rest.jaxrs.model.JobExecutionDtoCollection;
import org.folio.rest.jaxrs.model.JobExecutionProgress;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.JobExecutionService;
import org.folio.services.progress.BatchableJobExecutionProgress;
import org.folio.services.progress.BatchableJobExecutionProgressCodec;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class JobExecutionProgressVerticleIT extends AbstractIntegrationTest {

  private static final long VERIFY_TIMEOUT_MS = 10_000;
  private static final long QUIET_PERIOD_MS = 200;

  @Mock
  private JobExecutionProgressDao jobExecutionProgressDao;
  @Mock
  private JobExecutionService jobExecutionService;
  @Captor
  private ArgumentCaptor<StatusDto> statusCaptor;
  @Captor
  private ArgumentCaptor<JobExecution> jobExecutionCaptor;

  /* The shared Vert.x instance already runs a progress verticle consuming the same event bus address. */
  private Vertx verticleVertx;
  private MessageProducer<BatchableJobExecutionProgress> batchJobProgressProducer;
  private String jobExecutionId;
  private String tenantId;

  @BeforeEach
  void setUp() {
    jobExecutionId = UUID.randomUUID().toString();
    tenantId = UUID.randomUUID().toString();
    verticleVertx = Vertx.vertx();
    verticleVertx.eventBus().registerCodec(new BatchableJobExecutionProgressCodec());
    await(verticleVertx.deployVerticle(
      new JobExecutionProgressVerticle(jobExecutionProgressDao, jobExecutionService, kafkaConfig)));
    batchJobProgressProducer = getBatchJobProgressProducer(verticleVertx);
  }

  @AfterEach
  void tearDown() {
    await(verticleVertx.close());
  }

  @DisplayName("should update counts and publish job completed event when single progress is received")
  @Test
  void shouldUpdateCountsAndPublishJobCompleted_whenSingleProgressReceived() {
    // given
    var child = jobExecution(UUID.randomUUID().toString(), JobExecution.SubordinationType.COMPOSITE_CHILD)
      .withParentJobId(jobExecutionId);
    var parent = jobExecution(jobExecutionId, JobExecution.SubordinationType.COMPOSITE_PARENT);
    var progress = progress(child.getId(), 2, 1, 3);
    mockJobExecutions(child, parent);
    mockCompletionCounts(child.getId(), progress);
    when(jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(any(), any()))
      .thenReturn(Future.succeededFuture(child.withStatus(JobExecution.Status.COMMITTED)));
    mockChildren(parent, child);

    // when
    write(progress);

    // then
    verify(jobExecutionProgressDao, timeout(VERIFY_TIMEOUT_MS)).updateCompletionCounts(any(), eq(2), eq(1),
      eq(tenantId));
    assertThat(awaitJobCompletedEvents()).isNotEmpty();
  }

  @DisplayName("should not update snapshot status asynchronously when parent job is already committed")
  @Test
  void shouldNotUpdateSnapshotStatusAsync_whenParentAlreadyCommitted() {
    // given
    var child = jobExecution(UUID.randomUUID().toString(), JobExecution.SubordinationType.COMPOSITE_CHILD)
      .withParentJobId(jobExecutionId);
    var parent = jobExecution(jobExecutionId, JobExecution.SubordinationType.COMPOSITE_PARENT)
      .withStatus(JobExecution.Status.COMMITTED)
      .withUiStatus(JobExecution.UiStatus.RUNNING_COMPLETE);
    var progress = progress(child.getId(), 3, 0, 3);
    mockJobExecutions(child, parent);
    mockCompletionCounts(child.getId(), progress);
    // not expected to be called: lets a parent that is not skipped reach the asynchronous update verified below
    lenient()
      .when(jobExecutionService.getJobExecutionCollectionByParentId(eq(parent.getId()), anyInt(), anyInt(), any()))
      .thenReturn(Future.succeededFuture(childrenOf(child)));

    // when
    write(progress);

    // then
    verify(jobExecutionProgressDao, timeout(VERIFY_TIMEOUT_MS)).updateCompletionCounts(any(), eq(3), eq(0),
      eq(tenantId));
    verify(jobExecutionService, timeout(VERIFY_TIMEOUT_MS)).getJobExecutionById(eq(parent.getId()), any());
    verify(jobExecutionService, after(QUIET_PERIOD_MS).never()).updateJobExecutionWithSnapshotStatusAsync(any(), any());
  }

  @DisplayName("should update counts and publish job completed event when file splitting is disabled")
  @Test
  void shouldUpdateCountsAndPublishJobCompleted_whenSplitFileDisabled() {
    // given
    var child = jobExecution(UUID.randomUUID().toString(), JobExecution.SubordinationType.CHILD)
      .withParentJobId(jobExecutionId);
    var parent = jobExecution(jobExecutionId, JobExecution.SubordinationType.PARENT_SINGLE);
    var progress = progress(jobExecutionId, 2, 1, 3);
    when(jobExecutionService.getJobExecutionById(eq(parent.getId()), any()))
      .thenReturn(Future.succeededFuture(Optional.of(parent)));
    when(jobExecutionService.updateJobExecutionWithSnapshotStatus(any(), any()))
      .thenReturn(Future.succeededFuture(child));
    mockCompletionCounts(jobExecutionId, progress);

    // when
    write(progress);

    // then
    verify(jobExecutionProgressDao, timeout(VERIFY_TIMEOUT_MS)).updateCompletionCounts(any(), eq(2), eq(1),
      eq(tenantId));
    assertThat(awaitJobCompletedEvents()).isNotEmpty();
  }

  @DisplayName("should batch progress updates when multiple progresses are received")
  @Test
  void shouldBatchProgressUpdates_whenMultipleProgressesReceived() {
    // given
    var progress = progress(jobExecutionId, 1, 0, 3);
    mockCompletionCounts(jobExecutionId, progress);

    // when
    write(progress);
    write(progress);
    write(progress);

    // then
    verify(jobExecutionProgressDao, timeout(VERIFY_TIMEOUT_MS)).updateCompletionCounts(jobExecutionId, 3, 0, tenantId);
  }

  @DisplayName("should set error status and keep consuming when progress update fails")
  @Test
  void shouldSetErrorStatusAndKeepConsuming_whenProgressUpdateFails() {
    // given
    var progress = progress(jobExecutionId, 2, 1, 3);
    when(jobExecutionProgressDao.updateCompletionCounts(eq(jobExecutionId), anyInt(), anyInt(), any()))
      .thenReturn(Future.failedFuture(new RuntimeException("Something Happened")))
      .thenReturn(Future.succeededFuture(progress));

    // when
    write(progress);

    // then
    verify(jobExecutionService, timeout(VERIFY_TIMEOUT_MS)).updateJobExecutionStatus(any(), statusCaptor.capture(),
      any());
    verify(jobExecutionProgressDao).updateCompletionCounts(any(), anyInt(), anyInt(), eq(tenantId));
    assertThat(statusCaptor.getValue().getStatus()).isEqualTo(StatusDto.Status.ERROR);

    // when the consumer receives another message after the error
    write(progress);

    // then
    verify(jobExecutionProgressDao, timeout(VERIFY_TIMEOUT_MS).times(2))
      .updateCompletionCounts(any(), anyInt(), anyInt(), eq(tenantId));
  }

  @DisplayName("should commit job execution and publish job completed event when extra progress is received")
  @Test
  void shouldCommitJobExecutionAndPublishJobCompleted_whenExtraProgressReceived() {
    // given
    var jobExecution = jobExecution(jobExecutionId, JobExecution.SubordinationType.PARENT_SINGLE)
      .withParentJobId(jobExecutionId);
    var progress = progress(jobExecutionId, 2, 0, 1);
    when(jobExecutionService.getJobExecutionById(any(), any()))
      .thenReturn(Future.succeededFuture(Optional.of(jobExecution)));
    mockCompletionCounts(jobExecutionId, progress);
    when(jobExecutionService.updateJobExecutionWithSnapshotStatus(any(), any()))
      .thenReturn(Future.succeededFuture(jobExecution));

    // when
    write(progress);

    // then
    verify(jobExecutionProgressDao, timeout(VERIFY_TIMEOUT_MS)).updateCompletionCounts(jobExecutionId, 2, 0, tenantId);
    verify(jobExecutionService, timeout(VERIFY_TIMEOUT_MS))
      .updateJobExecutionWithSnapshotStatus(jobExecutionCaptor.capture(), any());
    assertThat(jobExecutionCaptor.getValue().getStatus()).isEqualTo(JobExecution.Status.COMMITTED);
    assertThat(awaitJobCompletedEvents()).isNotEmpty();
  }

  @DisplayName("should not update job execution when it is already completed")
  @Test
  void shouldNotUpdateJobExecution_whenAlreadyCompleted() {
    // given
    var jobExecution = jobExecution(UUID.randomUUID().toString(), JobExecution.SubordinationType.COMPOSITE_CHILD)
      .withParentJobId(jobExecutionId)
      .withStatus(JobExecution.Status.COMMITTED)
      .withUiStatus(JobExecution.UiStatus.RUNNING_COMPLETE)
      .withCompletedDate(new Date());
    // progress calculated after job completion upon receiving a DI_ERROR event,
    // produced when another module re-consumes a previously received event
    var progress = progress(jobExecution.getId(), 3, 1, 3);
    mockCompletionCounts(jobExecution.getId(), progress);
    when(jobExecutionService.getJobExecutionById(jobExecution.getId(), tenantId))
      .thenReturn(Future.succeededFuture(Optional.of(jobExecution)));

    // when
    write(progress);

    // then
    verify(jobExecutionProgressDao, timeout(VERIFY_TIMEOUT_MS))
      .updateCompletionCounts(jobExecution.getId(), 3, 1, tenantId);
    // the parent is looked up after the point where the job would have been updated
    verify(jobExecutionService, timeout(VERIFY_TIMEOUT_MS)).getJobExecutionById(jobExecutionId, tenantId);
    verify(jobExecutionService, never())
      .updateJobExecutionWithSnapshotStatus(argThat(job -> job.getId().equals(jobExecution.getId())), any());
  }

  private JobExecution jobExecution(String id, JobExecution.SubordinationType subordinationType) {
    return new JobExecution()
      .withId(id)
      .withHrId(1000)
      .withSubordinationType(subordinationType)
      .withStatus(JobExecution.Status.NEW)
      .withUiStatus(JobExecution.UiStatus.INITIALIZATION)
      .withSourcePath("importMarc.mrc")
      .withJobProfileInfo(new JobProfileInfo().withId(UUID.randomUUID().toString()).withName("Marc jobs profile"))
      .withUserId(UUID.randomUUID().toString());
  }

  private JobExecutionProgress progress(String id, int succeeded, int failed, int total) {
    return new JobExecutionProgress()
      .withJobExecutionId(id)
      .withCurrentlySucceeded(succeeded)
      .withCurrentlyFailed(failed)
      .withTotal(total);
  }

  private void write(JobExecutionProgress progress) {
    var params = new ConnectionParams(Map.of(XOkapiHeaders.URL, "http://localhost:8080",
      XOkapiHeaders.TENANT, tenantId, XOkapiHeaders.TOKEN, TOKEN));
    // the verticle registers its event bus handler after it has been deployed, so the first write can find none
    awaitUntil(() -> batchJobProgressProducer.write(new BatchableJobExecutionProgress(params, progress))
      .map(v -> true)
      .recover(failure -> Future.succeededFuture(false)), written -> written, EVENT_TIMEOUT);
  }

  private void mockJobExecutions(JobExecution child, JobExecution parent) {
    when(jobExecutionService.getJobExecutionById(eq(child.getId()), any()))
      .thenReturn(Future.succeededFuture(Optional.of(child)));
    when(jobExecutionService.getJobExecutionById(eq(parent.getId()), any()))
      .thenReturn(Future.succeededFuture(Optional.of(parent)));
    when(jobExecutionService.updateJobExecutionWithSnapshotStatus(any(), any()))
      .thenReturn(Future.succeededFuture(child));
  }

  private void mockCompletionCounts(String id, JobExecutionProgress progress) {
    when(jobExecutionProgressDao.updateCompletionCounts(eq(id), anyInt(), anyInt(), any()))
      .thenReturn(Future.succeededFuture(progress));
  }

  private void mockChildren(JobExecution parent, JobExecution child) {
    when(jobExecutionService.getJobExecutionCollectionByParentId(eq(parent.getId()), anyInt(), anyInt(), any()))
      .thenReturn(Future.succeededFuture(childrenOf(child)));
  }

  private JobExecutionDtoCollection childrenOf(JobExecution child) {
    return new JobExecutionDtoCollection()
      .withJobExecutions(List.of(new JobExecutionDto()
        .withId(child.getId())
        .withSubordinationType(JobExecutionDto.SubordinationType.COMPOSITE_CHILD)
        .withUiStatus(JobExecutionDto.UiStatus.RUNNING_COMPLETE)));
  }

  private List<?> awaitJobCompletedEvents() {
    return awaitEvents(formatToKafkaTopicName(DI_JOB_COMPLETED.value(), tenantId), consumerRecord -> true, 1);
  }
}
