package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.services.AbstractChunkProcessingService.UNIQUE_CONSTRAINT_VIOLATION_CODE;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.util.UUID;
import org.folio.dao.EventProcessedDao;
import org.folio.kafka.exception.DuplicateEventException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class EventProcessedServiceTest {

  private static final String EVENT_ID = UUID.randomUUID().toString();
  private static final String HANDLER_ID = UUID.randomUUID().toString();
  private static final String TENANT_ID = "diku";

  @Mock
  private EventProcessedDao eventProcessedDao;

  @InjectMocks
  private EventProcessedServiceImpl eventProcessedService;

  @DisplayName("should call DAO when event data is collected")
  @Test
  void shouldCallDao_whenDataIsCollected() {
    // given
    when(eventProcessedDao.save(HANDLER_ID, EVENT_ID, TENANT_ID)).thenReturn(Future.succeededFuture());

    // when
    eventProcessedService.collectData(HANDLER_ID, EVENT_ID, TENANT_ID);

    // then
    verify(eventProcessedDao).save(HANDLER_ID, EVENT_ID, TENANT_ID);
  }

  @DisplayName("should return failed future with duplicate event exception when constraint is violated")
  @ParameterizedTest
  @CsvSource({"collect data", "save and update counter"})
  void shouldFailWithDuplicateEventException_whenConstraintIsViolated(String scenario) {
    // given
    givenDaoFails(UNIQUE_CONSTRAINT_VIOLATION_CODE, "ConstrainViolation");

    // when
    Future<RowSet<Row>> future = eventProcessedService.collectData(HANDLER_ID, EVENT_ID, TENANT_ID);

    // then
    verify(eventProcessedDao).save(HANDLER_ID, EVENT_ID, TENANT_ID);
    assertThat(future.failed()).as(scenario).isTrue();
    assertThat(future.cause()).isInstanceOf(DuplicateEventException.class);
  }

  @DisplayName("should return failed future with DB exception when DB fails")
  @ParameterizedTest
  @CsvSource({"collect data", "save and update counter"})
  void shouldFailWithPgException_whenDbFails(String scenario) {
    // given
    givenDaoFails("ERROR_CODE", "DB is unavailable");

    // when
    Future<RowSet<Row>> future = eventProcessedService.collectData(HANDLER_ID, EVENT_ID, TENANT_ID);

    // then
    verify(eventProcessedDao).save(HANDLER_ID, EVENT_ID, TENANT_ID);
    assertThat(future.failed()).as(scenario).isTrue();
    assertThat(future.cause()).isInstanceOf(PgException.class);
  }

  private void givenDaoFails(String sqlState, String detail) {
    when(eventProcessedDao.save(HANDLER_ID, EVENT_ID, TENANT_ID))
      .thenReturn(Future.failedFuture(new PgException("DB error", "ERROR", sqlState, detail)));
  }
}
