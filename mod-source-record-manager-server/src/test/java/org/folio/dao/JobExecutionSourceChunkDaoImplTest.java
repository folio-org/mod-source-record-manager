package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.util.Collections;
import org.folio.GenericHandlerAnswer;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.JobExecutionSourceChunk;
import org.folio.rest.persist.Criteria.Criterion;
import org.folio.rest.persist.PostgresClient;
import org.folio.rest.persist.helpers.LocalRowSet;
import org.folio.rest.persist.interfaces.Results;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class JobExecutionSourceChunkDaoImplTest {

  private static final String TENANT_ID = "diku";

  private static final String TABLE_NAME = "job_execution_source_chunks";

  private final JobExecutionSourceChunk jobExecutionSourceChunk = new JobExecutionSourceChunk()
    .withId("67dfac11-1caf-4470-9ad1-d533f6360bdd")
    .withJobExecutionId("zxsrt6hm-1caf-4470-9ad1-d533f6360bdd")
    .withLast(false)
    .withState(JobExecutionSourceChunk.State.COMPLETED)
    .withChunkSize(10)
    .withProcessedAmount(42);

  @Mock
  private PostgresClientFactory postgresClientFactory;

  @Mock
  private PostgresClient pgClient;

  @InjectMocks
  private JobExecutionSourceChunkDaoImpl jobExecutionSourceChunkDao;

  @BeforeEach
  void setUp() {
    when(postgresClientFactory.createInstance(TENANT_ID))
      .thenReturn(pgClient);
  }

  @DisplayName("should return the chunk when found by id")
  @Test
  void shouldReturnEntity_whenFoundById() {
    // given
    Results<JobExecutionSourceChunk> queryResults = new Results<>();
    queryResults.setResults(Collections.singletonList(jobExecutionSourceChunk));
    when(pgClient.get(eq(TABLE_NAME), eq(JobExecutionSourceChunk.class), any(Criterion.class), eq(true)))
      .thenReturn(Future.succeededFuture(queryResults));

    // when
    var result = jobExecutionSourceChunkDao.getById(jobExecutionSourceChunk.getId(), TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    assertThat(result.result()).isPresent();
    JobExecutionSourceChunk receivedEntity = result.result().orElseThrow();
    assertThat(receivedEntity.getId()).isEqualTo(jobExecutionSourceChunk.getId());
    assertThat(receivedEntity.getJobExecutionId()).isEqualTo(jobExecutionSourceChunk.getJobExecutionId());
    assertThat(receivedEntity.getLast()).isEqualTo(jobExecutionSourceChunk.getLast());
    assertThat(receivedEntity.getState()).isEqualTo(jobExecutionSourceChunk.getState());
    assertThat(receivedEntity.getChunkSize()).isEqualTo(jobExecutionSourceChunk.getChunkSize());
    assertThat(receivedEntity.getProcessedAmount()).isEqualTo(jobExecutionSourceChunk.getProcessedAmount());
    verify(pgClient).get(eq(TABLE_NAME), eq(JobExecutionSourceChunk.class), any(Criterion.class), eq(true));
  }

  @DisplayName("should fail when PostgresClient throws on get by id")
  @Test
  void shouldFail_whenPgClientThrowsOnGetById() {
    // given
    doThrow(RuntimeException.class)
      .when(pgClient).get(eq(TABLE_NAME), eq(JobExecutionSourceChunk.class), any(Criterion.class), eq(true));

    // when
    var result = jobExecutionSourceChunkDao.getById(jobExecutionSourceChunk.getId(), TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    verify(pgClient).get(eq(TABLE_NAME), eq(JobExecutionSourceChunk.class), any(Criterion.class), eq(true));
  }

  @DisplayName("should return true when one row is deleted by id")
  @Test
  void shouldReturnTrue_whenDeletedById() {
    // given
    RowSet<Row> updateResult = new LocalRowSet(1);
    when(pgClient.delete(TABLE_NAME, jobExecutionSourceChunk.getId()))
      .thenReturn(Future.succeededFuture(updateResult));

    // when
    var result = jobExecutionSourceChunkDao.delete(jobExecutionSourceChunk.getId(), TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    assertThat(result.result()).isTrue();
    verify(pgClient).delete(TABLE_NAME, jobExecutionSourceChunk.getId());
  }

  @DisplayName("should fail when no chunk with the given id is found on update")
  @Test
  void shouldFail_whenEntityNotFoundOnUpdate() {
    // given
    RowSet<Row> sqlUpdateResult = when(mock(RowSet.class).rowCount()).thenReturn(0).getMock();
    AsyncResult<RowSet<Row>> updateResult = Future.succeededFuture(sqlUpdateResult);
    doAnswer(new GenericHandlerAnswer<>(updateResult, 4))
      .when(pgClient)
      .update(eq(TABLE_NAME), eq(jobExecutionSourceChunk), any(Criterion.class), eq(true), any(Handler.class));

    // when
    var result = jobExecutionSourceChunkDao.update(jobExecutionSourceChunk, TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    verify(pgClient).update(eq(TABLE_NAME), eq(jobExecutionSourceChunk), any(Criterion.class), eq(true),
      any(Handler.class));
  }

  @DisplayName("should fail when PostgresClient throws on update")
  @Test
  void shouldFail_whenPgClientThrowsOnUpdate() {
    // given
    doThrow(RuntimeException.class)
      .when(pgClient)
      .update(eq(TABLE_NAME), eq(jobExecutionSourceChunk), any(Criterion.class), eq(true), any(Handler.class));

    // when
    var result = jobExecutionSourceChunkDao.update(jobExecutionSourceChunk, TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    verify(pgClient).update(eq(TABLE_NAME), eq(jobExecutionSourceChunk), any(Criterion.class), eq(true),
      any(Handler.class));
  }
}
