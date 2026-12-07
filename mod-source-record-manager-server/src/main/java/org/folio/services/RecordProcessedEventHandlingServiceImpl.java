package org.folio.services;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import lombok.extern.log4j.Log4j2;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.progress.JobExecutionProgressService;
import org.folio.util.DataImportEventPayloadWithoutCurrentNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Log4j2
@Service
public class RecordProcessedEventHandlingServiceImpl implements EventHandlingService {

  public static final String ERRORS_KEY = "ERRORS";
  private static final String EMPTY_ARRAY = "[]";

  private final JobExecutionProgressService jobExecutionProgressService;
  private final JobExecutionService jobExecutionService;

  public RecordProcessedEventHandlingServiceImpl(@Autowired JobExecutionProgressService jobExecutionProgressService,
                                                 @Autowired JobExecutionService jobExecutionService) {
    this.jobExecutionProgressService = jobExecutionProgressService;
    this.jobExecutionService = jobExecutionService;
  }

  @Override
  public Future<Boolean> handle(String eventContent, ConnectionParams params) {
    DataImportEventPayload dataImportEventPayload;
    try {
      dataImportEventPayload = Json.decodeValue(eventContent, DataImportEventPayloadWithoutCurrentNode.class);
    } catch (DecodeException e) {
      log.warn("handle:: Failed to read eventContent {}", eventContent, e);
      return Future.failedFuture(e);
    }
    return handlePayload(dataImportEventPayload, eventContent, params);
  }

  private Future<Boolean> handlePayload(DataImportEventPayload dataImportEventPayload, String eventContent,
                                        ConnectionParams params) {
    Promise<Boolean> promise = Promise.promise();
    String jobExecutionId = dataImportEventPayload.getJobExecutionId();
    try {
      DataImportEventTypes eventType = DataImportEventTypes.valueOf(dataImportEventPayload.getEventType());
      boolean isError;
      if (DataImportEventTypes.DI_COMPLETED.equals(eventType)) {
        isError = hasErrors(dataImportEventPayload);
      } else if (DataImportEventTypes.DI_ERROR.equals(eventType)) {
        isError = true;
      } else {
        log.warn("handle:: Illegal event type specified '{}' ", eventType);
        return Future.succeededFuture(false);
      }

      updateCompletionCounts(jobExecutionId, isError, eventType, params, promise);
    } catch (Exception e) {
      log.warn("handle:: Failed to handle event {}", eventContent, e);
      updateJobStatusToError(jobExecutionId, params);
      promise.fail(e);
    }
    return promise.future();
  }

  private boolean hasErrors(DataImportEventPayload dataImportEventPayload) {
    JsonArray errors = new JsonArray(dataImportEventPayload.getContext().get(ERRORS_KEY) != null
                                     ? dataImportEventPayload.getContext().get(ERRORS_KEY)
                                     : EMPTY_ARRAY);
    return !errors.isEmpty();
  }

  private void updateCompletionCounts(String jobExecutionId, boolean isError, DataImportEventTypes eventType,
                                      ConnectionParams params, Promise<Boolean> promise) {
    int successCount = isError ? 0 : 1;
    int errorCount = isError ? 1 : 0;
    jobExecutionProgressService.updateCompletionCounts(jobExecutionId, successCount, errorCount, params)
      .onComplete(ar -> {
        if (ar.failed()) {
          log.warn("handle:: Failed to handle {} event", eventType, ar.cause());
          updateJobStatusToError(jobExecutionId, params)
            .onComplete(statusAr -> promise.fail(ar.cause()));
        } else {
          promise.complete(true);
        }
      });
  }

  private Future<JobExecution> updateJobStatusToError(String jobExecutionId, ConnectionParams params) {
    return jobExecutionService.updateJobExecutionStatus(jobExecutionId, new StatusDto()
      .withStatus(StatusDto.Status.ERROR)
      .withErrorStatus(StatusDto.ErrorStatus.FILE_PROCESSING_ERROR), params);
  }
}
