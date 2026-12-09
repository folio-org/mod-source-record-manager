package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;
import java.util.UUID;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.persist.PostgresClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class JobExecutionDaoImplUnitTest {

  private static final String TENANT_ID = "diku";

  private final JobExecution jobExecution = new JobExecution()
    .withId("5105b55a-b9a3-4f76-9402-a5243ea63c95")
    .withHrId(1000)
    .withParentJobId("5105b55a-b9a3-4f76-9402-a5243ea63c95")
    .withSubordinationType(JobExecution.SubordinationType.PARENT_SINGLE)
    .withStatus(JobExecution.Status.NEW)
    .withUiStatus(JobExecution.UiStatus.INITIALIZATION)
    .withSourcePath("importMarc.mrc")
    .withJobProfileInfo(new JobProfileInfo().withId(UUID.randomUUID().toString()).withName("Marc jobs profile"))
    .withUserId(UUID.randomUUID().toString());

  @Mock
  private PostgresClientFactory postgresClientFactory;

  @Mock
  private PostgresClient pgClient;

  @InjectMocks
  private JobExecutionDaoImpl jobExecutionDao;

  @BeforeEach
  void setUp() {
    when(postgresClientFactory.createInstance(TENANT_ID))
      .thenReturn(pgClient);
  }

  @DisplayName("should return updated job execution when one row is updated")
  @Test
  void shouldReturnUpdatedEntity_whenOneRowUpdated() {
    // given
    givenUpdatedRows(1);

    // when
    var result = jobExecutionDao.updateJobExecution(jobExecution, TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    assertThat(result.result().getId()).isEqualTo(jobExecution.getId());
    assertThat(result.result().getHrId()).isEqualTo(jobExecution.getHrId());
    assertThat(result.result().getParentJobId()).isEqualTo(jobExecution.getParentJobId());
    assertThat(result.result().getSubordinationType()).isEqualTo(jobExecution.getSubordinationType());
    assertThat(result.result().getStatus()).isEqualTo(jobExecution.getStatus());
    assertThat(result.result().getUiStatus()).isEqualTo(jobExecution.getUiStatus());
    assertThat(result.result().getSourcePath()).isEqualTo(jobExecution.getSourcePath());
    assertThat(result.result().getUserId()).isEqualTo(jobExecution.getUserId());
    assertThat(result.result().getJobProfileInfo().getId()).isEqualTo(jobExecution.getJobProfileInfo().getId());
    assertThat(result.result().getJobProfileInfo().getName()).isEqualTo(jobExecution.getJobProfileInfo().getName());
    assertThat(result.result().getJobProfileInfo().getHidden()).isEqualTo(jobExecution.getJobProfileInfo().getHidden());
    verify(pgClient).execute(anyString(), any(Tuple.class));
  }

  @DisplayName("should fail when no job execution with the given id is found")
  @Test
  void shouldFail_whenEntityNotFound() {
    // given
    givenUpdatedRows(0);

    // when
    var result = jobExecutionDao.updateJobExecution(jobExecution, TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    verify(pgClient).execute(anyString(), any(Tuple.class));
  }

  @DisplayName("should fail when PostgresClient returns a failed future")
  @Test
  void shouldFail_whenPgClientReturnsFailedFuture() {
    // given
    when(pgClient.execute(anyString(), any(Tuple.class)))
      .thenReturn(Future.failedFuture("simulated failure"));

    // when
    var result = jobExecutionDao.updateJobExecution(jobExecution, TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    verify(pgClient).execute(anyString(), any(Tuple.class));
  }

  @DisplayName("should fail when PostgresClient throws an exception")
  @Test
  void shouldFail_whenPgClientThrows() {
    // given
    doThrow(RuntimeException.class)
      .when(pgClient).execute(anyString(), any(Tuple.class));

    // when
    var result = jobExecutionDao.updateJobExecution(jobExecution, TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    verify(pgClient).execute(anyString(), any(Tuple.class));
  }

  private void givenUpdatedRows(int rowCount) {
    RowSet<Row> sqlUpdateResult = when(mock(RowSet.class).rowCount()).thenReturn(rowCount).getMock();
    when(pgClient.execute(anyString(), any(Tuple.class))).thenReturn(Future.succeededFuture(sqlUpdateResult));
  }
}
