package org.folio.verticle.consumers;

import static java.lang.String.format;
import static org.folio.verticle.consumers.util.JobExecutionUtils.isNeedToSkip;

import io.vertx.core.Future;
import io.vertx.core.impl.future.FailedFuture;
import io.vertx.core.json.Json;
import io.vertx.core.json.jackson.DatabindCodec;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import javax.ws.rs.NotFoundException;
import lombok.extern.log4j.Log4j2;
import org.folio.kafka.AsyncRecordHandler;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.ChunkProcessingService;
import org.folio.services.JobExecutionService;
import org.folio.services.exceptions.InvalidJobProfileForFileException;
import org.folio.services.exceptions.RawChunkRecordsParsingException;
import org.folio.services.exceptions.RecordsPublishingException;
import org.folio.services.flowcontrol.RawRecordsFlowControlService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

@Log4j2
@Component
@Qualifier("RawMarcChunksKafkaHandler")
public class RawMarcChunksKafkaHandler implements AsyncRecordHandler<String, byte[]> {

  private final ChunkProcessingService eventDrivenChunkProcessingService;
  private final RawRecordsFlowControlService flowControlService;
  private final JobExecutionService jobExecutionService;

  public RawMarcChunksKafkaHandler(@Autowired @Qualifier("eventDrivenChunkProcessingService")
                                   ChunkProcessingService eventDrivenChunkProcessingService,
                                   @Autowired RawRecordsFlowControlService flowControlService,
                                   @Autowired JobExecutionService jobExecutionService) {
    this.eventDrivenChunkProcessingService = eventDrivenChunkProcessingService;
    this.jobExecutionService = jobExecutionService;
    this.flowControlService = flowControlService;
  }

  @Override
  public Future<String> handle(KafkaConsumerRecord<String, byte[]> record) {
    var chunk = ChunkContext.from(record.headers());

    return jobExecutionService.getJobExecutionById(chunk.jobExecutionId(), chunk.okapiParams().getTenantId())
      .compose(jobExecutionOptional -> jobExecutionOptional
        .map(jobExecution -> handleChunk(record, jobExecution, chunk))
        .orElse(Future.failedFuture(new NotFoundException(
          format("Couldn't find JobExecution with id %s chunkId:%s chunkNumber: %s", chunk.jobExecutionId(),
            chunk.chunkId(), chunk.chunkNumber())))));
  }

  private Future<String> handleChunk(KafkaConsumerRecord<String, byte[]> record, JobExecution jobExecution,
                                     ChunkContext chunk) {
    if (isNeedToSkip(jobExecution)) {
      log.info("handle:: do not handle because jobExecution with id: {} was cancelled", chunk.jobExecutionId());
      flowControlService.triggerNextChunksFetch(chunk.okapiParams().getTenantId());
      return Future.succeededFuture(record.key());
    }

    try {
      Event event = DatabindCodec.mapper().readValue(record.value(), Event.class);
      log.debug("handle:: Starting to handle of raw mark chunks from Kafka for event type: {} "
                + "jobExecutionId: {} chunkId: {}", event.getEventType(), chunk.jobExecutionId(), chunk.chunkId());
      RawRecordsDto rawRecordsDto = Json.decodeValue(event.getEventPayload(), RawRecordsDto.class);
      return processRawRecords(record.key(), rawRecordsDto, jobExecution, chunk);
    } catch (Exception e) {
      log.warn("handle:: Can't process kafka record, jobExecutionId: {}", chunk.jobExecutionId(), e);
      return new FailedFuture<>(e);
    }
  }

  private Future<String> processRawRecords(String recordKey, RawRecordsDto rawRecordsDto, JobExecution jobExecution,
                                           ChunkContext chunk) {
    if (!rawRecordsDto.getRecordsMetadata().getLast()) {
      flowControlService.trackChunkReceivedEvent(chunk.okapiParams().getTenantId(),
        rawRecordsDto.getInitialRecords().size());
    }

    log.debug("handle:: RawRecordsDto has been received, starting processing jobExecutionId: {} "
              + "chunkId: {} chunkNumber: {} - {}", chunk.jobExecutionId(), chunk.chunkId(), chunk.chunkNumber(),
      rawRecordsDto.getRecordsMetadata());

    return eventDrivenChunkProcessingService
      .processChunk(rawRecordsDto, jobExecution, chunk.okapiParams())
      .compose(b -> {
        log.debug("handle:: RawRecordsDto processing has been completed chunkId: {} chunkNumber: {} - {} "
                  + "for jobExecutionId: {}", chunk.chunkId(), chunk.chunkNumber(),
          rawRecordsDto.getRecordsMetadata(), chunk.jobExecutionId());
        return Future.succeededFuture(recordKey);
      }, th -> handleProcessingFailure(th, rawRecordsDto, chunk));
  }

  private Future<String> handleProcessingFailure(Throwable th, RawRecordsDto rawRecordsDto, ChunkContext chunk) {
    switch (th) {
      case DuplicateEventException ignored -> handleDuplicate(rawRecordsDto, chunk);
      case RecordsPublishingException ignored ->
        log.warn("handle:: RawRecordsDto entries publishing to Kafka has failed for chunkId: {} "
                 + "chunkNumber: {} - {} for jobExecutionId: {}", chunk.chunkId(), chunk.chunkNumber(),
          rawRecordsDto.getRecordsMetadata(), chunk.jobExecutionId(), th);
      case InvalidJobProfileForFileException ignored -> handleInvalidJobProfile(rawRecordsDto, chunk);
      case null, default -> {
        log.warn("handle:: RawRecordsDto processing has failed with errors chunkId: {} "
                 + "chunkNumber: {} - {} for jobExecutionId: {}", chunk.chunkId(), chunk.chunkNumber(),
          rawRecordsDto.getRecordsMetadata(), chunk.jobExecutionId(), th);
        return Future.failedFuture(new RawChunkRecordsParsingException(th, rawRecordsDto));
      }
    }
    return Future.failedFuture(th);
  }

  private void handleDuplicate(RawRecordsDto rawRecordsDto, ChunkContext chunk) {
    log.info("handle:: Duplicate RawRecordsDto processing has been skipped for chunkId: {} "
             + "chunkNumber: {} - {} for jobExecutionId: {}", chunk.chunkId(), chunk.chunkNumber(),
      rawRecordsDto.getRecordsMetadata(), chunk.jobExecutionId());
    if (!rawRecordsDto.getRecordsMetadata().getLast()) {
      flowControlService.trackChunkDuplicateEvent(chunk.okapiParams().getTenantId(),
        rawRecordsDto.getInitialRecords().size());
    }
  }

  private void handleInvalidJobProfile(RawRecordsDto rawRecordsDto, ChunkContext chunk) {
    jobExecutionService.updateJobExecutionStatus(chunk.jobExecutionId(), new StatusDto()
        .withStatus(StatusDto.Status.ERROR)
        .withErrorStatus(StatusDto.ErrorStatus.FILE_PROCESSING_ERROR),
      chunk.okapiParams());
    log.warn("handle:: Invalid job profile selected for uploaded file for chunkId: {} "
             + "chunkNumber: {} - {} for jobExecutionId: {} chunkNUmber - {}", chunk.chunkId(), chunk.chunkNumber(),
      rawRecordsDto.getRecordsMetadata(), chunk.jobExecutionId(), chunk.chunkNumber());
  }
}
