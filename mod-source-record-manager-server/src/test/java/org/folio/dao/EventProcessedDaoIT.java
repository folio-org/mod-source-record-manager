package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;

import io.vertx.junit5.VertxTestContext;
import io.vertx.pgclient.PgException;
import java.util.UUID;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class EventProcessedDaoIT extends AbstractIntegrationTest {

  private static final String DUPLICATE_KEY_MESSAGE =
    "ERROR: duplicate key value violates unique constraint \"events_processed_pkey\" (23505)";

  private String handlerId;
  private String eventId;
  private EventProcessedDao eventProcessedDao;

  @BeforeEach
  void setUp() {
    handlerId = UUID.randomUUID().toString();
    eventId = UUID.randomUUID().toString();
    eventProcessedDao = new EventProcessedDaoImpl(new PostgresClientFactory(vertx));
  }

  @DisplayName("should save event processed")
  @Test
  void shouldSaveEventProcessed(VertxTestContext context) {
    // when & then
    eventProcessedDao.save(handlerId, eventId, TENANT_ID)
      .onComplete(context.succeeding(rows -> context.verify(() -> {
        assertThat(rows.rowCount()).isEqualTo(1);
        context.completeNow();
      })));
  }

  @DisplayName("should throw constraint violation when the same event is saved twice")
  @Test
  void shouldThrowConstraintViolation_whenSameEventSavedTwice(VertxTestContext context) {
    // given
    await(eventProcessedDao.save(handlerId, eventId, TENANT_ID));

    // when & then
    eventProcessedDao.save(handlerId, eventId, TENANT_ID)
      .onComplete(context.failing(cause -> context.verify(() -> {
        assertThat(cause).isInstanceOf(PgException.class).hasMessage(DUPLICATE_KEY_MESSAGE);
        context.completeNow();
      })));
  }

  @DisplayName("should throw constraint violation when saving and decreasing counter for a saved event")
  @Test
  void shouldThrowConstraintViolation_whenSavingAndDecreasingCounter(VertxTestContext context) {
    // given
    await(eventProcessedDao.save(handlerId, eventId, TENANT_ID));

    // when & then
    eventProcessedDao.save(handlerId, eventId, TENANT_ID)
      .onComplete(context.failing(cause -> context.verify(() -> {
        assertThat(cause).isInstanceOf(PgException.class).hasMessage(DUPLICATE_KEY_MESSAGE);
        context.completeNow();
      })));
  }
}
