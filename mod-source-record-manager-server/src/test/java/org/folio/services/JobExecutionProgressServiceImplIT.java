package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.onContext;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import io.vertx.core.CompositeFuture;
import io.vertx.core.Future;
import io.vertx.junit5.VertxTestContext;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import javax.ws.rs.BadRequestException;
import org.folio.dao.JobExecutionDaoImpl;
import org.folio.dao.JobExecutionProgressDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionProgress;
import org.folio.services.progress.JobExecutionProgressService;
import org.folio.services.progress.JobExecutionProgressServiceImpl;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class JobExecutionProgressServiceImplIT extends AbstractIntegrationTest {
  private final InitJobExecutionsRqDto initJobExecutionsRqDto = new InitJobExecutionsRqDto()
    .withFiles(List.of(new File().withName("importBib1.bib")))
    .withSourceType(InitJobExecutionsRqDto.SourceType.FILES)
    .withUserId(OKAPI_USER_ID);
  private PostgresClientFactory postgresClientFactory;
  private JobExecutionDaoImpl jobExecutionDao;
  private JobExecutionServiceImpl jobExecutionService;
  private JobExecutionProgressDaoImpl jobExecutionProgressDao;
  private JobExecutionProgressService jobExecutionProgressService;
  private ConnectionParams params;

  @BeforeEach
  void setUp() {
    postgresClientFactory = spy(new PostgresClientFactory(vertx));
    jobExecutionDao = spy(new JobExecutionDaoImpl(postgresClientFactory));
    jobExecutionProgressDao = spy(new JobExecutionProgressDaoImpl(postgresClientFactory));
    jobExecutionService = spy(new JobExecutionServiceImpl(jobExecutionDao, kafkaConfig));
    jobExecutionProgressService = spy(new JobExecutionProgressServiceImpl(jobExecutionProgressDao,
      postgresClientFactory, jobExecutionDao, vertx));
    params = new ConnectionParams(Map.of(XOkapiHeaders.URL, mockServerUrl(), XOkapiHeaders.TENANT, TENANT_ID,
      XOkapiHeaders.TOKEN, TOKEN));
  }

  @DisplayName("should init progress")
  @Test
  void shouldInitProgress(VertxTestContext context) {
    // given
    int expectedTotalRecords = 62;

    Future<JobExecutionProgress> future =
      onContext(vertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
        .compose(initJobExecutionsRsDto -> jobExecutionProgressService.initializeJobExecutionProgress(
          initJobExecutionsRsDto.getParentJobExecutionId(), expectedTotalRecords, TENANT_ID))
        .compose(progress -> jobExecutionProgressService.getByJobExecutionId(progress.getJobExecutionId(), TENANT_ID)));

    // when & then
    future.onComplete(context.succeeding(progress -> context.verify(() -> {
      assertThat(progress.getTotal()).isEqualTo(expectedTotalRecords);
      context.completeNow();
    })));
  }

  @DisplayName("should return failed future when job execution does not exist")
  @Test
  void shouldReturnFailedFuture_whenJobExecutionDoesNotExist(VertxTestContext context) {
    // given
    int totalRecords = 62;
    String jobExecId = UUID.randomUUID().toString();

    Future<JobExecutionProgress> future =
      jobExecutionProgressService.initializeJobExecutionProgress(jobExecId, totalRecords, TENANT_ID);

    // when & then
    future.onComplete(context.failingThenComplete());
  }

  @DisplayName("should not return failed future when job execution id duplicates")
  @Test
  void shouldNotReturnFailedFuture_whenJobExecutionIdDuplicates(VertxTestContext context) {
    // given
    int expectedTotalRecords = 62;

    Future<CompositeFuture> future =
      onContext(vertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
        .compose(initJobExecutionsRsDto -> {
          Future<JobExecutionProgress> future1 =
            jobExecutionProgressService.initializeJobExecutionProgress(initJobExecutionsRsDto.getParentJobExecutionId(),
              expectedTotalRecords, TENANT_ID);
          Future<JobExecutionProgress> future2 =
            jobExecutionProgressService.initializeJobExecutionProgress(initJobExecutionsRsDto.getParentJobExecutionId(),
              expectedTotalRecords, TENANT_ID);
          return Future.join(Arrays.asList(future1, future2));
        }));

    // when & then
    future.onComplete(context.succeedingThenComplete());
  }

  @DisplayName("should update progress")
  @Test
  void shouldUpdateProgress(VertxTestContext context) {
    // given
    int expectedTotalRecords = 42;
    int expectedSucceededRecords = 40;
    int expectedFailedRecords = 2;

    Future<JobExecutionProgress> future =
      onContext(vertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
        .compose(initJobExecutionsRsDto -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params))
        .compose(initJobExecutionsRsDto -> jobExecutionProgressService.initializeJobExecutionProgress(
          initJobExecutionsRsDto.getParentJobExecutionId(), expectedTotalRecords, TENANT_ID))
        .compose(progress -> jobExecutionProgressService.updateJobExecutionProgress(progress.getJobExecutionId(),
          progressToUpdate ->
            progressToUpdate.withCurrentlySucceeded(expectedSucceededRecords)
              .withCurrentlyFailed(expectedFailedRecords),
          TENANT_ID)));

    // when & then
    future.onComplete(context.succeeding(progress -> context.verify(() -> {
      assertThat(progress.getTotal()).isEqualTo(expectedTotalRecords);
      assertThat(progress.getCurrentlySucceeded()).isEqualTo(expectedSucceededRecords);
      assertThat(progress.getCurrentlyFailed()).isEqualTo(expectedFailedRecords);
      context.completeNow();
    })));
  }

  @DisplayName("should update counts")
  @Test
  void shouldUpdateCounts(VertxTestContext context) {
    // given
    int expectedTotalRecords = 42;
    int expectedSucceededRecords = 40;
    int expectedFailedRecords = 2;

    Future<Void> future =
      onContext(vertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
        .compose(initJobExecutionsRsDto -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params))
        .compose(initJobExecutionsRsDto -> jobExecutionProgressService.initializeJobExecutionProgress(
          initJobExecutionsRsDto.getParentJobExecutionId(), expectedTotalRecords, TENANT_ID))
        .compose(progress ->
          jobExecutionProgressService.updateCompletionCounts(progress.getJobExecutionId(), expectedSucceededRecords,
            expectedFailedRecords, params)));

    // when & then
    future.onComplete(context.succeedingThenComplete());
  }

  @DisplayName("should return failed future on update when progress does not exist")
  @Test
  void shouldReturnFailedFutureOnUpdate_whenProgressDoesNotExist(VertxTestContext context) {
    // given
    int succeededRecords = 7;
    String jobExecutionId = UUID.randomUUID().toString();

    Future<JobExecutionProgress> future =
      jobExecutionProgressService.updateJobExecutionProgress(jobExecutionId, progressToUpdate ->
        progressToUpdate.withCurrentlySucceeded(succeededRecords), TENANT_ID);

    // when & then
    future.onComplete(context.failingThenComplete());
  }

  @DisplayName("should skip snapshot status update when parent job has completed status")
  @Test
  void shouldSkipSnapshotStatusUpdate_whenParentJobHasCompletedStatus(VertxTestContext context) {
    // given
    JobExecution parentJobExecution = new JobExecution()
      .withId(UUID.randomUUID().toString())
      .withSubordinationType(JobExecution.SubordinationType.COMPOSITE_PARENT)
      .withUiStatus(JobExecution.UiStatus.RUNNING_COMPLETE);

    doReturn(Future.succeededFuture(Optional.of(parentJobExecution)))
      .when(jobExecutionDao).getJobExecutionById(eq(parentJobExecution.getId()), anyString());

    Future<JobExecution> future =
      jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(parentJobExecution, params);

    // when & then
    future.onComplete(context.failing(cause -> context.verify(() -> {
      assertThat(cause.getMessage()).isEqualTo(String.format(
        "updateJobExecutionWithSnapshotStatusAsync:: Parent job with jobExecutionId=%s already has completed "
        + "status. Skipping update.",
        parentJobExecution.getId()));
      verify(jobExecutionDao, never()).updateBlocking(anyString(), any(), anyString());
      context.completeNow();
    })));
  }

  @DisplayName("should update snapshot status when parent job has no completed status")
  @Test
  void shouldUpdateSnapshotStatus_whenParentJobHasNoCompletedStatus(VertxTestContext context) {
    // given
    JobExecution parentJobExecution = new JobExecution()
      .withId(UUID.randomUUID().toString())
      .withSubordinationType(JobExecution.SubordinationType.COMPOSITE_PARENT)
      .withStatus(JobExecution.Status.PROCESSING_IN_PROGRESS)
      .withUiStatus(JobExecution.UiStatus.RUNNING);

    doReturn(Future.succeededFuture(Optional.of(parentJobExecution)))
      .when(jobExecutionDao).getJobExecutionById(eq(parentJobExecution.getId()), anyString());
    doReturn(Future.succeededFuture(parentJobExecution))
      .when(jobExecutionDao).updateBlocking(eq(parentJobExecution.getId()), any(), anyString());

    Future<JobExecution> future =
      jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(parentJobExecution, params);

    // when & then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result).isEqualTo(parentJobExecution);
      verify(jobExecutionDao).updateBlocking(anyString(), any(), anyString());
      context.completeNow();
    })));
  }

  @DisplayName("should fail snapshot status update when parent job not found")
  @Test
  void shouldFailSnapshotStatusUpdate_whenParentJobNotFound(VertxTestContext context) {
    // given
    JobExecution parentJobExecution = new JobExecution()
      .withId(UUID.randomUUID().toString())
      .withSubordinationType(JobExecution.SubordinationType.COMPOSITE_PARENT)
      .withStatus(JobExecution.Status.PROCESSING_IN_PROGRESS)
      .withUiStatus(JobExecution.UiStatus.RUNNING);

    doReturn(Future.succeededFuture(Optional.empty()))
      .when(jobExecutionDao).getJobExecutionById(eq(parentJobExecution.getId()), anyString());

    Future<JobExecution> future =
      jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(parentJobExecution, params);

    // when & then
    future.onComplete(context.failing(cause -> context.verify(() -> {
      assertThat(cause.getMessage()).isEqualTo(
        String.format("updateJobExecutionWithSnapshotStatusAsync:: Couldn't find parent job with jobExecutionId=%s",
          parentJobExecution.getId()));
      context.completeNow();
    })));
  }

  @DisplayName("should update snapshot status when job is not a parent")
  @Test
  void shouldUpdateSnapshotStatus_whenJobIsNotParent(VertxTestContext context) {
    // given
    JobExecution jobExecution = new JobExecution()
      .withId(UUID.randomUUID().toString())
      .withStatus(JobExecution.Status.COMMITTED)
      .withSubordinationType(JobExecution.SubordinationType.CHILD);

    doReturn(Future.succeededFuture(jobExecution))
      .when(jobExecutionDao).updateBlocking(eq(jobExecution.getId()), any(), anyString());

    Future<JobExecution> future = jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(jobExecution, params);

    // when & then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result).isEqualTo(jobExecution);
      verify(jobExecutionDao).updateBlocking(anyString(), any(), anyString());
      context.completeNow();
    })));
  }

  @DisplayName("should update job execution status to committed only once on multiple attempts")
  @Test
  void shouldUpdateJobExecutionStatusToCommittedOnlyOnceOnMultipleAttempts(VertxTestContext context) {
    // given
    String parentJobId = UUID.randomUUID().toString();

    JobExecution parentToUpdate =
      compositeParent(parentJobId, JobExecution.Status.COMMITTED, JobExecution.UiStatus.RUNNING_COMPLETE);

    JobExecution initialStateInDb =
      compositeParent(parentJobId, JobExecution.Status.PROCESSING_IN_PROGRESS, JobExecution.UiStatus.RUNNING);

    stubSingleSuccessfulCommit(parentJobId, initialStateInDb, parentToUpdate);

    Future<JobExecution> winnerAttempt =
      jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(parentToUpdate, params);
    Future<JobExecution> loserAttemptDao =
      jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(parentToUpdate, params);
    Future<JobExecution> loserAttemptService =
      jobExecutionService.updateJobExecutionWithSnapshotStatusAsync(parentToUpdate, params);

    // when & then
    Future.all(winnerAttempt, loserAttemptDao, loserAttemptService).onComplete(ar -> context.verify(() -> {
      assertThat(winnerAttempt.succeeded()).as("The winner must finish successfully.").isTrue();
      assertThat(winnerAttempt.result()).isNotNull();

      assertThat(loserAttemptDao.failed()).as("The loser (via DAO) should finish with an error.").isTrue();
      assertThat(loserAttemptDao.cause()).isInstanceOf(BadRequestException.class)
        .hasMessageContaining("DAO: Job is already committed");

      assertThat(loserAttemptService.failed()).as("The loser (via the service) finish end with an error.").isTrue();
      assertThat(loserAttemptService.cause()).isInstanceOf(BadRequestException.class)
        .hasMessageContaining("already has completed status. Skipping update.");

      context.completeNow();
    }));
  }

  private void stubSingleSuccessfulCommit(String parentJobId, JobExecution initialStateInDb,
                                          JobExecution parentToUpdate) {
    doReturn(Future.succeededFuture(Optional.of(initialStateInDb)))
      .doReturn(Future.succeededFuture(Optional.of(initialStateInDb)))
      .doReturn(Future.succeededFuture(Optional.of(parentToUpdate)))
      .when(jobExecutionService).getJobExecutionById(eq(parentJobId), anyString());

    doReturn(Future.succeededFuture(parentToUpdate))
      .doReturn(Future.failedFuture(new BadRequestException("DAO: Job is already committed")))
      .when(jobExecutionDao).updateBlocking(eq(parentJobId), any(), anyString());

    doReturn(Future.succeededFuture(new JobExecution()))
      .when(jobExecutionService).updateSnapshotStatus(any(JobExecution.class), any(ConnectionParams.class));
  }

  private static JobExecution compositeParent(String id, JobExecution.Status status, JobExecution.UiStatus uiStatus) {
    return new JobExecution()
      .withId(id)
      .withSubordinationType(JobExecution.SubordinationType.COMPOSITE_PARENT)
      .withStatus(status)
      .withUiStatus(uiStatus);
  }
}
