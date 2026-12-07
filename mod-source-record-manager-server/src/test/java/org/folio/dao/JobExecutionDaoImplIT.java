package org.folio.dao;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.onContext;
import static org.folio.rest.jaxrs.model.JobExecution.SubordinationType.CHILD;
import static org.folio.rest.persist.PostgresClient.convertToPsqlStandard;
import static org.folio.support.JournalRecordBuilder.journalRecord;

import io.vertx.core.CompositeFuture;
import io.vertx.core.Future;
import io.vertx.junit5.VertxTestContext;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.DeleteJobExecutionsResp;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitJobExecutionsRsDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionCompositeDetailDto;
import org.folio.rest.jaxrs.model.JobExecutionCompositeDetailsDto;
import org.folio.rest.jaxrs.model.JobExecutionDetail;
import org.folio.rest.jaxrs.model.JobExecutionDto;
import org.folio.rest.jaxrs.model.JobExecutionDto.SubordinationType;
import org.folio.rest.jaxrs.model.JobExecutionDtoCollection;
import org.folio.rest.jaxrs.model.JobExecutionProgress;
import org.folio.rest.jaxrs.model.JobExecutionSourceChunk;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.JobExecutionService;
import org.folio.services.JobExecutionServiceImpl;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

public class JobExecutionDaoImplIT extends AbstractIntegrationTest {
  private static final String GENERIC_SELECT_QUERY_TO_GET_COUNT = "select count(*) from %s where %s IN ('%s')";
  private final InitJobExecutionsRqDto initJobExecutionsRqDto = new InitJobExecutionsRqDto()
    .withFiles(Arrays.asList(
      new File().withName("importBib1.bib"),
      new File().withName("importBib2.bib")))
    .withSourceType(InitJobExecutionsRqDto.SourceType.FILES)
    .withUserId(OKAPI_USER_ID);
  private JobExecutionDaoImpl jobExecutionDao;
  private JournalRecordDaoImpl journalRecordDao;
  private JobExecutionSourceChunkDaoImpl jobExecutionSourceChunkDao;
  private JobExecutionProgressDao jobExecutionProgressDao;
  private JobExecutionService jobExecutionService;
  private ConnectionParams params;

  @BeforeEach
  void setUp() {
    var postgresClientFactory = new PostgresClientFactory(vertx);
    jobExecutionDao = new JobExecutionDaoImpl(postgresClientFactory);
    journalRecordDao = new JournalRecordDaoImpl(postgresClientFactory);
    jobExecutionSourceChunkDao = new JobExecutionSourceChunkDaoImpl(postgresClientFactory);
    jobExecutionProgressDao = new JobExecutionProgressDaoImpl(postgresClientFactory);
    params = new ConnectionParams(Map.of(XOkapiHeaders.URL, mockServerUrl(), XOkapiHeaders.TENANT, TENANT_ID,
      XOkapiHeaders.TOKEN, TOKEN));
    jobExecutionService = new JobExecutionServiceImpl(jobExecutionDao, kafkaConfig);
  }

  @DisplayName("should substitute job execution progress to job executions")
  @Test
  void shouldSubstituteJobExecutionProgressToJobExecutions(VertxTestContext context) {
    // when
    var jobExecutions =
      onContext(vertx, () -> jobExecutionService.initializeJobExecutions(initJobExecutionsRqDto, params)
        .map(InitJobExecutionsRsDto::getJobExecutions)
        .compose(this::createProgressForJobExecutions)
        .compose(ar -> jobExecutionDao.getJobExecutionsWithoutParentMultiple(new JobExecutionFilter(), null, 0, 10,
          params.getTenantId()))
        .map(JobExecutionDtoCollection::getJobExecutions));

    // then
    jobExecutions
      .compose(found -> Future.all(found.stream().map(this::withStoredProgress).toList()))
      .onComplete(context.succeeding(results -> context.verify(() -> {
        assertThat(results.<StoredProgress>list()).isNotEmpty().allSatisfy(StoredProgress::assertSubstituted);
        context.completeNow();
      })));
  }

  @DisplayName("should delete records marked for job executions deletion")
  @Test
  void shouldDeleteRecordsMarkedForJobExecutionsDeletion(VertxTestContext context) {
    /*
      A job execution finished 3 days ago and was soft deleted afterwards.
      The periodic job hard deletes soft deleted jobs older than 2 days.
    */
    // given
    Instant completedDate = LocalDateTime.now().minusDays(3).atOffset(ZoneOffset.UTC).toInstant();

    // when
    var rowCounts = prepareDataForDeletion(completedDate)
      .compose(jobExecution -> softDelete(jobExecution.getId())
        .map(reply -> {
          JobExecutionDetail detail = reply.getJobExecutionDetails().getFirst();
          context.verify(() -> {
            assertThat(detail.getJobExecutionId()).isEqualTo(jobExecution.getId());
            assertThat(detail.getIsDeleted()).isTrue();
          });
          return jobExecution.getId();
        }))
      .compose(jobExecutionId -> jobExecutionDao.hardDeleteJobExecutions(2, TENANT_ID)
        .compose(deleted -> countRows(jobExecutionId)));

    // then
    rowCounts.onComplete(context.succeeding(counts -> context.verify(() -> {
      assertThat(counts).containsOnly(0);
      context.completeNow();
    })));
  }

  @DisplayName("should not delete when job execution ids not match")
  @Test
  void shouldNotDelete_whenJobExecutionIdsNotMatch(VertxTestContext context) {
    /*
      A job execution finished 3 days ago, but another job execution was soft deleted.
      The initial one is not soft deleted, so it has to stay.
    */
    // given
    Instant completedDate = LocalDateTime.now().minusDays(3).atOffset(ZoneOffset.UTC).toInstant();

    // when
    var rowCounts = prepareDataForDeletion(completedDate)
      .compose(jobExecution -> softDelete(UUID.randomUUID().toString()).map(jobExecution.getId()))
      .compose(jobExecutionId -> jobExecutionDao.hardDeleteJobExecutions(2, TENANT_ID)
        .compose(deleted -> countRows(jobExecutionId)));

    // then
    rowCounts.onComplete(context.succeeding(counts -> context.verify(() -> {
      assertThat(counts).containsOnly(1);
      context.completeNow();
    })));
  }

  @DisplayName("should not delete when completed date not exceeds")
  @Test
  void shouldNotDelete_whenCompletedDateNotExceeds(VertxTestContext context) {
    /*
      A job execution finished 1 day ago and was soft deleted.
      It is not older than 2 days, so it has to stay.
    */
    // given
    Instant completedDate = LocalDateTime.now().minusDays(1).atOffset(ZoneOffset.UTC).toInstant();

    // when
    var rowCounts = prepareDataForDeletion(completedDate)
      .compose(jobExecution -> softDelete(jobExecution.getId())
        .map(reply -> {
          JobExecutionDetail detail = reply.getJobExecutionDetails().getFirst();
          context.verify(() -> {
            assertThat(detail.getJobExecutionId()).isEqualTo(jobExecution.getId());
            assertThat(detail.getIsDeleted()).isTrue();
          });
          return jobExecution.getId();
        }))
      .compose(jobExecutionId -> jobExecutionDao.hardDeleteJobExecutions(2, TENANT_ID)
        .compose(deleted -> countRows(jobExecutionId)));

    // then
    rowCounts.onComplete(context.succeeding(counts -> context.verify(() -> {
      assertThat(counts).containsOnly(1);
      context.completeNow();
    })));
  }

  @DisplayName("should not delete when job has not soft deleted")
  @Test
  void shouldNotDelete_whenJobHasNotSoftDeleted(VertxTestContext context) {
    /*
      A job execution finished 3 days ago but was never soft deleted, so it has to stay.
    */
    // given
    Instant completedDate = LocalDateTime.now().minusDays(3).atOffset(ZoneOffset.UTC).toInstant();

    // when
    var rowCounts = prepareDataForDeletion(completedDate)
      .map(JobExecution::getId)
      .compose(jobExecutionId -> jobExecutionDao.hardDeleteJobExecutions(2, TENANT_ID)
        .compose(deleted -> countRows(jobExecutionId)));

    // then
    rowCounts.onComplete(context.succeeding(counts -> context.verify(() -> {
      assertThat(counts).containsOnly(1);
      context.completeNow();
    })));
  }

  @DisplayName("should aggregate composite details and progress of all children")
  @Test
  void shouldAggregateCompositeDetailsAndProgress(VertxTestContext context) {
    // given: the n-th status gets n children, so that each status has a unique number of them
    var statuses = oneStatusDtoPerStatus();
    var executions = constructAndPostCompositeInitJobExecutionRqDto("test-name", childCount(statuses.size()));

    // when
    var result = Future.all(setUpCompositeChildren(executions, statuses))
      .compose(v -> findWithoutCompositeChildren());

    // then
    result.onComplete(context.succeeding(collection -> context.verify(() -> {
      assertThat(collection.getTotalRecords()).isEqualTo(1);
      var execution = collection.getJobExecutions().getFirst();
      var details = execution.getCompositeDetails();

      assertCompositeStates(details);

      assertThat(execution.getProgress().getCurrent())
        .isEqualTo(
          2 + 2 * 4 + 3 * 8 + 4 * 16 + 5 * 32 + 6 * 64 + 7 * 128 + 8 * 256 + 9 * 512 + 10 * 1024 + 11 * 2048);
      assertThat(execution.getProgress().getTotal())
        .isEqualTo(10 + 2 * 20 + 3 * 40 + 4 * 80 + 5 * 160 + 6 * 320 + 7 * 640 + 8 * 1280 + 9 * 2560 + 10 * 5120
                   + 11 * 10240);
      context.completeNow();
    })));
  }

  @DisplayName("should return no composite details when composite job has no children")
  @Test
  void shouldReturnNoCompositeDetails_whenCompositeJobHasNoChildren(VertxTestContext context) {
    // given
    constructAndPostCompositeInitJobExecutionRqDto("test-name", 0);

    // when & then
    findWithoutCompositeChildren()
      .onComplete(context.succeeding(result -> context.verify(() -> {
        assertThat(result.getTotalRecords()).isEqualTo(1);
        assertThat(result.getJobExecutions().getFirst().getCompositeDetails()).isNull();
        context.completeNow();
      })));
  }

  private Future<StoredProgress> withStoredProgress(JobExecutionDto jobExecution) {
    return jobExecutionProgressDao.getByJobExecutionId(jobExecution.getId(), params.getTenantId())
      .map(progress -> new StoredProgress(jobExecution, progress));
  }

  private Future<RowSet<Row>> createProgressForJobExecutions(List<JobExecution> jobExecutions) {
    Random random = new Random();
    Future<RowSet<Row>> future = Future.succeededFuture();

    for (JobExecution jobExecution : jobExecutions) {
      if (jobExecution.getSubordinationType().equals(CHILD)) {
        JobExecutionProgress progress = new JobExecutionProgress().withJobExecutionId(jobExecution.getId())
          .withCurrentlySucceeded(random.nextInt(10))
          .withCurrentlyFailed(random.nextInt(10))
          .withTotal(random.nextInt(10));
        future = future.compose(ar -> jobExecutionProgressDao.save(progress, params.getTenantId()));
      }
    }
    return future;
  }

  private Future<JobExecution> prepareDataForDeletion(Instant completedDate) {
    InitJobExecutionsRsDto response =
      constructAndPostInitJobExecutionRqDto(1);
    List<JobExecution> createdJobExecutions = response.getJobExecutions();
    assertThat(createdJobExecutions.size()).isEqualTo(1);
    JobExecution jobExec = createdJobExecutions.getFirst();

    jobExec.withCompletedDate(Date.from(completedDate));

    JobExecutionProgress jobExecutionProgress = new JobExecutionProgress()
      .withJobExecutionId(jobExec.getId())
      .withTotal(1)
      .withCurrentlySucceeded(1)
      .withCurrentlyFailed(0);

    JournalRecord journalRecord = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .created(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC)
      .entity(UUID.randomUUID().toString(), null)
      .build();

    JobExecutionSourceChunk jobExecutionSourceChunk = completedChunk(jobExec.getId());

    return jobExecutionDao.updateJobExecution(jobExec, TENANT_ID).compose(jobExecution -> {
      Future<RowSet<Row>> saveProgressFuture = jobExecutionProgressDao.save(jobExecutionProgress, TENANT_ID);
      Future<String> saveJournalFuture = journalRecordDao.save(journalRecord, TENANT_ID);
      Future<String> saveSourceChunkFuture = jobExecutionSourceChunkDao.save(jobExecutionSourceChunk, TENANT_ID);
      return Future.all(saveProgressFuture, saveJournalFuture, saveSourceChunkFuture)
        .compose(ar -> Future.succeededFuture(jobExecution));
    });
  }

  private Future<DeleteJobExecutionsResp> softDelete(String jobExecutionId) {
    return jobExecutionDao.softDeleteJobExecutionsByIds(List.of(jobExecutionId), TENANT_ID);
  }

  /**
   * Counts the rows left for the job execution in each table that hard deletion cleans up.
   */
  private Future<List<Integer>> countRows(String jobExecutionId) {
    var counts = List.of(
      countRows(jobExecutionId, "job_execution", "id"),
      countRows(jobExecutionId, "job_execution_progress", "job_execution_id"),
      countRows(jobExecutionId, "journal_records", "job_execution_id"),
      countRows(jobExecutionId, "job_execution_source_chunks", "jobexecutionid"));
    return Future.all(counts).map(CompositeFuture::list);
  }

  private Future<Integer> countRows(String jobExecutionId, String tableName, String fieldName) {
    String query = format(GENERIC_SELECT_QUERY_TO_GET_COUNT,
      convertToPsqlStandard(TENANT_ID) + "." + tableName, fieldName, jobExecutionId);
    return new PostgresClientFactory(vertx).createInstance(TENANT_ID).execute(query)
      .map(rows -> rows.iterator().next().getLong(0).intValue());
  }

  private Future<JobExecutionDtoCollection> findWithoutCompositeChildren() {
    var filter = new JobExecutionFilter().withSubordinationTypeNotAny(List.of(SubordinationType.COMPOSITE_CHILD));
    return jobExecutionDao.getJobExecutionsWithoutParentMultiple(filter, null, 0, 100, params.getTenantId());
  }

  private static int childCount(int groups) {
    return groups * (groups + 1) / 2;
  }

  /**
   * Gives the first child the first status, the next two the second status and so on, doubling the counts.
   */
  private List<Future<Void>> setUpCompositeChildren(List<JobExecution> executions, List<StatusDto> statuses) {
    return IntStream.range(0, statuses.size())
      .boxed()
      .flatMap(group -> IntStream.rangeClosed(childCount(group) + 1, childCount(group + 1))
        .mapToObj(
          child -> setStatusAndRecordsForCompositeChild(executions.get(child), statuses.get(group), 1 << group)))
      .toList();
  }

  private static void assertState(JobExecutionCompositeDetailDto state, int chunks, int currentlyProcessed, int total) {
    assertThat(state)
      .extracting(JobExecutionCompositeDetailDto::getChunksCount,
        JobExecutionCompositeDetailDto::getCurrentlyProcessedCount,
        JobExecutionCompositeDetailDto::getTotalRecordsCount)
      .containsExactly(chunks, currentlyProcessed, total);
  }

  private Future<Void> setStatusAndRecordsForCompositeChild(JobExecution execution, StatusDto status, int baseCount) {
    updateJobExecutionStatus(execution, status);
    return jobExecutionProgressDao.save(new JobExecutionProgress().withJobExecutionId(execution.getId())
      .withCurrentlySucceeded(baseCount)
      .withCurrentlyFailed(baseCount)
      .withTotal(baseCount * 10), params.getTenantId()).mapEmpty();
  }

  private static void assertCompositeStates(JobExecutionCompositeDetailsDto details) {
    assertState(details.getNewState(), 1, 2, 10);
    assertState(details.getFileUploadedState(), 2, 2 * 4, 2 * 20);
    assertState(details.getParsingInProgressState(), 3, 3 * 8, 3 * 40);
    assertState(details.getParsingFinishedState(), 4, 4 * 16, 4 * 80);
    assertState(details.getProcessingInProgressState(), 5, 5 * 32, 5 * 160);
    assertState(details.getProcessingFinishedState(), 6, 6 * 64, 6 * 320);
    assertState(details.getCommitInProgressState(), 7, 7 * 128, 7 * 640);
    assertState(details.getCommittedState(), 8, 8 * 256, 8 * 1280);
    assertState(details.getErrorState(), 9, 9 * 512, 9 * 2560);
    assertState(details.getDiscardedState(), 10, 10 * 1024, 10 * 5120);
    assertState(details.getCancelledState(), 11, 11 * 2048, 11 * 10240);
  }

  private static List<StatusDto> oneStatusDtoPerStatus() {
    return List.of(
      new StatusDto().withStatus(StatusDto.Status.NEW),
      new StatusDto().withStatus(StatusDto.Status.FILE_UPLOADED),
      new StatusDto().withStatus(StatusDto.Status.PARSING_IN_PROGRESS),
      new StatusDto().withStatus(StatusDto.Status.PARSING_FINISHED),
      new StatusDto().withStatus(StatusDto.Status.PROCESSING_IN_PROGRESS),
      new StatusDto().withStatus(StatusDto.Status.PROCESSING_FINISHED),
      new StatusDto().withStatus(StatusDto.Status.COMMIT_IN_PROGRESS),
      new StatusDto().withStatus(StatusDto.Status.COMMITTED),
      new StatusDto().withStatus(StatusDto.Status.ERROR).withErrorStatus(StatusDto.ErrorStatus.FILE_PROCESSING_ERROR),
      new StatusDto().withStatus(StatusDto.Status.DISCARDED),
      new StatusDto().withStatus(StatusDto.Status.CANCELLED));
  }

  private static JobExecutionSourceChunk completedChunk(String jobExecutionId) {
    return new JobExecutionSourceChunk()
      .withId("67dfac11-1caf-4470-9ad1-d533f6360bdd")
      .withJobExecutionId(jobExecutionId)
      .withLast(false)
      .withState(JobExecutionSourceChunk.State.COMPLETED)
      .withChunkSize(10)
      .withProcessedAmount(42);
  }

  private record StoredProgress(JobExecutionDto jobExecution, Optional<JobExecutionProgress> progress) {

    void assertSubstituted() {
      assertThat(progress).hasValueSatisfying(stored -> {
        assertThat(jobExecution.getProgress().getTotal()).isEqualTo(stored.getTotal());
        assertThat(jobExecution.getProgress().getCurrent())
          .isEqualTo(stored.getCurrentlySucceeded() + stored.getCurrentlyFailed());
      });
    }
  }
}
