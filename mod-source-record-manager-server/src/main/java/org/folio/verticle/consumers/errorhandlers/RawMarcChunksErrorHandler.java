package org.folio.verticle.consumers.errorhandlers;

import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;

import io.vertx.core.json.Json;
import io.vertx.core.json.jackson.DatabindCodec;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import javax.ws.rs.NotFoundException;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.kafka.KafkaConfig;
import org.folio.kafka.KafkaHeaderUtils;
import org.folio.kafka.ProcessRecordErrorHandler;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.exceptions.InvalidJobProfileForFileException;
import org.folio.services.exceptions.RawChunkRecordsParsingException;
import org.folio.services.exceptions.RecordsPublishingException;
import org.folio.services.util.EventHandlingUtil;
import org.folio.services.util.RecordConversionUtil;
import org.folio.verticle.consumers.ChunkContext;
import org.folio.verticle.consumers.errorhandlers.payloadbuilders.DiErrorPayloadBuilder;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

@Log4j2
@Component
@Qualifier("RawMarcChunksErrorHandler")
public class RawMarcChunksErrorHandler implements ProcessRecordErrorHandler<String, byte[]> {

  private static final String LAST_CHUNK_HEADER = "EOF";

  private final KafkaConfig kafkaConfig;
  private final List<DiErrorPayloadBuilder> errorPayloadBuilders;
  private final ParsedRecordsDiErrorProvider parsedRecordsErrorProvider;

  public RawMarcChunksErrorHandler(KafkaConfig kafkaConfig, List<DiErrorPayloadBuilder> errorPayloadBuilders,
                                   ParsedRecordsDiErrorProvider parsedRecordsErrorProvider) {
    this.kafkaConfig = kafkaConfig;
    this.errorPayloadBuilders = errorPayloadBuilders;
    this.parsedRecordsErrorProvider = parsedRecordsErrorProvider;
  }

  @Override
  public void handle(Throwable throwable, KafkaConsumerRecord<String, byte[]> record) {
    Event event;
    try {
      event = DatabindCodec.mapper().readValue(record.value(), Event.class);
    } catch (IOException e) {
      log.error("Something happened while deserializing kafka record", e);
      return;
    }
    var chunk = ChunkContext.from(record.headers());
    String lastChunk = chunk.okapiParams().getHeaders().get(LAST_CHUNK_HEADER);

    if (StringUtils.isNotBlank(lastChunk)) {
      logLastChunkFailure(throwable, chunk);
    } else {
      sendErrorByCause(throwable, event, chunk);
    }
  }

  private void sendErrorByCause(Throwable throwable, Event event, ChunkContext chunk) {
    ConnectionParams okapiParams = chunk.okapiParams();
    String jobExecutionId = chunk.jobExecutionId();
    String chunkId = chunk.chunkId();
    String tenantId = okapiParams.getTenantId();
    if (throwable instanceof RecordsPublishingException exception) {
      for (Record failedRecord : exception.getFailedRecords()) {
        sendDiErrorEvent(throwable, okapiParams, jobExecutionId, tenantId, failedRecord);
      }
    } else if (throwable instanceof DuplicateEventException) {
      RawRecordsDto rawRecordsDto = Json.decodeValue(event.getEventPayload(), RawRecordsDto.class);
      log.info("handle:: Duplicate event received, skipping parsing for jobExecutionId: {} , tenantId: {}, "
               + "chunkId:{}, totalRecords: {}, cause: {}", jobExecutionId, tenantId, chunkId,
        rawRecordsDto.getInitialRecords().size(), throwable.getMessage());
    } else if (throwable instanceof InvalidJobProfileForFileException exception) {
      handleIncompatibleJobProfileError(exception, jobExecutionId, okapiParams);
    } else if (throwable instanceof RawChunkRecordsParsingException exception) {
      handleRecordsParsingError(exception, jobExecutionId, chunkId, okapiParams);
    } else {
      sendDiErrorEvent(throwable, okapiParams, jobExecutionId, tenantId, null);
    }
  }

  private void logLastChunkFailure(Throwable throwable, ChunkContext chunk) {
    String jobExecutionId = chunk.jobExecutionId();
    String tenantId = chunk.okapiParams().getTenantId();
    String chunkId = chunk.chunkId();
    if (throwable instanceof DuplicateEventException || throwable instanceof NotFoundException) {
      log.warn("handle:: Source chunk with jobExecutionId: {} , tenantId: {}, chunkId: {} marked as last, "
               + "prevent sending DI error, cause: {}: {}", jobExecutionId, tenantId, chunkId,
        throwable.getClass().getSimpleName(), throwable.getMessage());
    } else {
      log.warn("handle:: Source chunk with jobExecutionId: {} , tenantId: {}, chunkId: {} marked as last, "
               + "prevent sending DI error", jobExecutionId, tenantId, chunkId, throwable);
    }
  }

  private void handleRecordsParsingError(RawChunkRecordsParsingException exception, String jobExecutionId,
                                         String chunkId, ConnectionParams okapiParams) {
    parsedRecordsErrorProvider.getParsedRecordsFromInitialRecords(okapiParams, jobExecutionId, chunkId,
        exception.getRawRecordsDto())
      .onComplete(ar -> {
        List<Record> parsedRecords = ar.result();
        if (CollectionUtils.isNotEmpty(parsedRecords)) {
          for (Record rec : parsedRecords) {
            sendDiError(exception, jobExecutionId, okapiParams, rec);
          }
        } else {
          sendDiError(exception, jobExecutionId, okapiParams, null);
        }
      });
  }

  private void handleIncompatibleJobProfileError(InvalidJobProfileForFileException exception, String jobExecutionId,
                                                 ConnectionParams okapiParams) {
    // sends di_error event only for one record from incoming chunk to provide only one entry in the import log
    List<Record> records = exception.getRecords();
    if (!records.isEmpty()) {
      sendDiError(exception, jobExecutionId, okapiParams, records.getFirst());
    } else {
      sendDiError(exception, jobExecutionId, okapiParams, null);
    }
  }

  private void sendDiErrorEvent(Throwable throwable,
                                ConnectionParams okapiParams,
                                String jobExecutionId,
                                String tenantId,
                                Record record) {
    if (record != null) {
      okapiParams.getHeaders().put(DataImportHeaders.RECORD_ID, record.getId());
      for (DiErrorPayloadBuilder payloadBuilder : errorPayloadBuilders) {
        if (payloadBuilder.isEligible(record.getRecordType())) {
          log.info("sendDiErrorEvent:: Start building DI_ERROR payload for jobExecutionId {} and recordId {}",
            jobExecutionId, record.getId());
          payloadBuilder.buildEventPayload(throwable, okapiParams, jobExecutionId, record)
            .compose(payload -> EventHandlingUtil.sendEventToKafka(tenantId, Json.encode(payload), DI_ERROR.value(),
              KafkaHeaderUtils.kafkaHeadersFromMap(okapiParams.getHeaders()), kafkaConfig, null));
          return;
        }
      }
      log.warn("sendDiErrorEvent:: Appropriate DI_ERROR payload builder not found, "
               + "DI_ERROR without records info will be send");
    }
    sendDiError(throwable, jobExecutionId, okapiParams, null);
  }

  private void sendDiError(Throwable throwable, String jobExecutionId, ConnectionParams okapiParams, Record record) {
    HashMap<String, String> context = new HashMap<>();
    context.put(DataImportContextKeys.ERROR, throwable.getMessage());
    if (record != null) {
      context.put(DataImportContextKeys.INCOMING_RECORD_ID, record.getId());
      if (record.getRecordType() != null) {
        context.put(RecordConversionUtil.getEntityType(record).value(), Json.encode(record));
      }
    }

    DataImportEventPayload payload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withJobExecutionId(jobExecutionId)
      .withOkapiUrl(okapiParams.getConnectionUrl())
      .withTenant(okapiParams.getTenantId())
      .withToken(okapiParams.getToken())
      .withContext(context);
    EventHandlingUtil.sendEventToKafka(okapiParams.getTenantId(), Json.encode(payload), DI_ERROR.value(),
      KafkaHeaderUtils.kafkaHeadersFromMap(okapiParams.getHeaders()), kafkaConfig, null);
  }
}
