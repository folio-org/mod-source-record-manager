package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.Record;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.persist.PostgresClient;
import org.folio.services.migration.CustomMigration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class RuleMigrationChangeLogDaoImplTest {

  private static final UUID MIGRATION_ID = UUID.randomUUID();
  private static final String TENANT_ID = "test";
  private static final String ERROR_MESSAGE = "Error occurred";

  @InjectMocks
  private RuleMigrationChangeLogDaoImpl changeLogDao;

  @Mock
  private PostgresClientFactory postgresClientFactory;

  @Mock
  private PostgresClient pgClient;

  @Mock
  private CustomMigration customMigration;

  @Mock
  private RowSet<Row> rowSet;

  @BeforeEach
  void setUp() {
    when(postgresClientFactory.createInstance(TENANT_ID)).thenReturn(pgClient);
  }

  @DisplayName("should return empty list when there are no rows")
  @Test
  void shouldReturnEmptyList_whenNoRows() {
    // given
    when(rowSet.spliterator()).thenReturn(Stream.<Row>empty().spliterator());
    givenSelectResult(Future.succeededFuture(rowSet));

    // when
    var result = changeLogDao.getMigrationIds(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    assertThat(result.result()).isNotNull().isEmpty();
  }

  @DisplayName("should return migration ids when rows exist")
  @Test
  void shouldReturnMigrationIds_whenRowsExist() {
    // given
    var row = mock(Row.class);
    when(row.getUUID("migration_id")).thenReturn(MIGRATION_ID);
    when(rowSet.spliterator()).thenReturn(Stream.of(row).spliterator());
    givenSelectResult(Future.succeededFuture(rowSet));

    // when
    var result = changeLogDao.getMigrationIds(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    assertThat(result.result()).containsExactly(MIGRATION_ID);
  }

  @DisplayName("should fail when select of migration ids fails")
  @Test
  void shouldFail_whenSelectFails() {
    // given
    givenSelectResult(Future.failedFuture(new RuntimeException(ERROR_MESSAGE)));

    // when
    var result = changeLogDao.getMigrationIds(TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    assertThat(result.cause()).hasMessage(ERROR_MESSAGE);
  }

  @DisplayName("should succeed when insert of the change log succeeds")
  @Test
  void shouldSucceed_whenSaveExecutes() {
    // given
    givenMigration();
    when(pgClient.execute(anyString(), any(Tuple.class)))
      .thenReturn(Future.succeededFuture(rowSet));

    // when
    var result = changeLogDao.save(customMigration, TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
  }

  @DisplayName("should fail when insert of the change log fails")
  @Test
  void shouldFail_whenSaveExecutionFails() {
    // given
    givenMigration();
    when(pgClient.execute(anyString(), any(Tuple.class)))
      .thenReturn(Future.failedFuture(new RuntimeException(ERROR_MESSAGE)));

    // when
    var result = changeLogDao.save(customMigration, TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    assertThat(result.cause()).hasMessage(ERROR_MESSAGE);
  }

  private void givenMigration() {
    when(customMigration.getMigrationId()).thenReturn(MIGRATION_ID);
    when(customMigration.getRecordType()).thenReturn(Record.RecordType.MARC_AUTHORITY);
    when(customMigration.getDescription()).thenReturn("description");
  }

  private void givenSelectResult(AsyncResult<RowSet<Row>> selectResult) {
    doAnswer(invocation -> {
      Handler<AsyncResult<RowSet<Row>>> handler = invocation.getArgument(2);
      handler.handle(selectResult);
      return null;
    }).when(pgClient).selectRead(anyString(), any(Tuple.class), any(Handler.class));
  }
}
