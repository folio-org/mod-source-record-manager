package org.folio.services;

import static org.folio.services.AbstractChunkProcessingService.UNIQUE_CONSTRAINT_VIOLATION_CODE;

import io.vertx.core.Future;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import org.folio.dao.EventProcessedDao;
import org.folio.kafka.exception.DuplicateEventException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service("eventProcessedService")
public class EventProcessedServiceImpl implements EventProcessedService {

  private final EventProcessedDao eventProcessedDao;

  @Autowired
  public EventProcessedServiceImpl(EventProcessedDao eventProcessedDao) {
    this.eventProcessedDao = eventProcessedDao;
  }

  @Override
  public Future<RowSet<Row>> collectData(String handlerId, String eventId, String tenantId) {
    return eventProcessedDao.save(handlerId, eventId, tenantId)
      .recover(throwable -> handleFailures(throwable, handlerId, eventId));
  }

  private <T> Future<T> handleFailures(Throwable throwable, String handlerId, String eventId) {
    return (throwable instanceof PgException pgException && pgException.getSqlState()
      .equals(UNIQUE_CONSTRAINT_VIOLATION_CODE))
           ? Future.failedFuture(new DuplicateEventException(
      String.format("Event with eventId=%s for handlerId=%s is already processed.", eventId, handlerId)))
           : Future.failedFuture(throwable);
  }
}
