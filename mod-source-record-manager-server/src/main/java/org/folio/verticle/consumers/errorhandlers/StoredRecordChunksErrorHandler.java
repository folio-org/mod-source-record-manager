package org.folio.verticle.consumers.errorhandlers;

import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.services.util.EventHandlingUtil.sendEventToKafka;

import io.vertx.core.json.Json;
import io.vertx.core.json.jackson.DatabindCodec;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.producer.KafkaHeader;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import lombok.extern.log4j.Log4j2;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.kafka.KafkaConfig;
import org.folio.kafka.KafkaHeaderUtils;
import org.folio.kafka.ProcessRecordErrorHandler;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.rest.jaxrs.model.DataImportEventPayload;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordsBatchResponse;
import org.folio.services.exceptions.RecordsPublishingException;
import org.folio.services.util.RecordConversionUtil;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

@Log4j2
@Component
@Qualifier("StoredRecordChunksErrorHandler")
public class StoredRecordChunksErrorHandler implements ProcessRecordErrorHandler<String, byte[]> {

  private static final String CHUNK_NUMBER = "chunkNumber";

  private final KafkaConfig kafkaConfig;

  public StoredRecordChunksErrorHandler(KafkaConfig kafkaConfig) {
    this.kafkaConfig = kafkaConfig;
  }

  @Override
  public void handle(Throwable throwable, KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord) {
    List<KafkaHeader> kafkaHeaders = kafkaConsumerRecord.headers();
    ConnectionParams okapiParams = ConnectionParams.createSystemUserConnectionParams(
      KafkaHeaderUtils.kafkaHeadersToMap(kafkaHeaders));
    String jobExecutionId = okapiParams.getHeaders().get(DataImportHeaders.JOB_EXECUTION_ID);

    // process for specific failure processed records from Exception body
    if (throwable instanceof RecordsPublishingException) {
      List<Record> failedRecords = ((RecordsPublishingException) throwable).getFailedRecords();
      for (Record failedRecord : failedRecords) {
        sendDiErrorForRecord(jobExecutionId, failedRecord, okapiParams, failedRecord.getErrorRecord().getDescription());
      }
    } else if (throwable instanceof DuplicateEventException) {
      log.info(throwable.getMessage());
    } else {
      // process for all other cases that will include all records
      sendDiErrorForAllRecords(throwable, kafkaConsumerRecord, jobExecutionId, okapiParams);
    }
  }

  private void sendDiErrorForAllRecords(Throwable throwable, KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord,
                                        String jobExecutionId, ConnectionParams okapiParams) {
    Event event;
    try {
      event = DatabindCodec.mapper().readValue(kafkaConsumerRecord.value(), Event.class);
    } catch (IOException e) {
      log.error("Could not deserialize kafka record", e);
      return;
    }
    RecordsBatchResponse recordCollection = Json.decodeValue(event.getEventPayload(), RecordsBatchResponse.class);
    for (Record targetRecord : recordCollection.getRecords()) {
      sendDiErrorForRecord(jobExecutionId, targetRecord, okapiParams, throwable.getMessage());
    }
  }

  private void sendDiErrorForRecord(String jobExecutionId, Record targetRecord, ConnectionParams okapiParams,
                                    String errorMsg) {
    var context = new HashMap<String, String>();
    context.put(RecordConversionUtil.getEntityType(targetRecord).value(), Json.encode(targetRecord));
    context.put(DataImportContextKeys.ERROR, errorMsg);
    DataImportEventPayload errorPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withJobExecutionId(jobExecutionId)
      .withOkapiUrl(okapiParams.getConnectionUrl())
      .withTenant(okapiParams.getTenantId())
      .withToken(okapiParams.getToken())
      .withContext(context);

    okapiParams.getHeaders().put(DataImportHeaders.RECORD_ID, targetRecord.getId());

    String chunkNumber = okapiParams.getHeaders().get(CHUNK_NUMBER);

    sendEventToKafka(okapiParams.getTenantId(), Json.encode(errorPayload), DI_ERROR.value(),
      KafkaHeaderUtils.kafkaHeadersFromMap(okapiParams.getHeaders()), kafkaConfig, null)
      .onFailure(th -> log.warn(
        "sendDiErrorForRecord:: Error publishing DI_ERROR event for jobExecutionId: {} , recordId: {}, chunkNumber: {}",
        errorPayload.getJobExecutionId(), targetRecord.getId(), chunkNumber, th));
  }
}
