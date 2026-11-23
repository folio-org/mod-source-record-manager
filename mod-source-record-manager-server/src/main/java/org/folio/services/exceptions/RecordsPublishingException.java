package org.folio.services.exceptions;

import java.util.List;
import org.folio.rest.jaxrs.model.Record;

/**
 * Exception that accumulates records that published to Kafka with errors. This exception used in error handlers to
 * send DI_ERROR for each failed record.
 */
public class RecordsPublishingException extends RuntimeException implements ReportedToImportLog {
  private final List<Record> failedRecords;

  public RecordsPublishingException(String message, List<Record> failedRecords) {
    super(message);
    this.failedRecords = failedRecords;
  }

  public List<Record> getFailedRecords() {
    return failedRecords;
  }
}
