package org.folio.services.util;

import static org.folio.services.util.RecordConversionUtil.RECORDS;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.producer.KafkaHeader;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import java.util.List;
import java.util.UUID;
import lombok.extern.log4j.Log4j2;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.kafka.KafkaConfig;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.kafka.SimpleKafkaProducerManager;
import org.folio.kafka.services.KafkaProducerRecordBuilder;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.EventMetadata;
import org.folio.rest.jaxrs.model.RecordCollection;
import org.folio.rest.tools.utils.ModuleName;
import org.folio.services.exceptions.RecordsPublishingException;

@Log4j2
public final class EventHandlingUtil {

  private EventHandlingUtil() {
  }

  /**
   * Prepares and sends event with payload to kafka.
   *
   * @param tenantId     tenant id
   * @param eventPayload eventPayload in String representation
   * @param eventType    eventType
   * @param kafkaHeaders kafka headers
   * @param kafkaConfig  kafka config
   * @return completed future with true if event was sent successfully
   */
  public static Future<Boolean> sendEventToKafka(String tenantId, String eventPayload, String eventType,
                                                 List<KafkaHeader> kafkaHeaders, KafkaConfig kafkaConfig, String key) {
    return sendEventToKafka(createEvent(eventPayload, eventType, tenantId), kafkaHeaders, kafkaConfig, key);
  }

  /**
   * Sends an already built event (keeping its id and metadata) to kafka, e.g. to redeliver an event.
   */
  public static Future<Boolean> sendEventToKafka(Event event, List<KafkaHeader> kafkaHeaders,
                                                 KafkaConfig kafkaConfig, String key) {
    String eventType = event.getEventType();
    String eventPayload = event.getEventPayload();
    String tenantId = event.getEventMetadata().getTenantId();
    String topicName = createTopicName(eventType, tenantId, kafkaConfig);
    KafkaProducerRecord<String, String> record = createProducerRecord(event, key, topicName, kafkaHeaders);

    String chunkId = extractHeader(kafkaHeaders, DataImportHeaders.CHUNK_ID);
    String recordId = extractHeader(kafkaHeaders, DataImportHeaders.RECORD_ID);
    String jobExecutionId = extractHeader(kafkaHeaders, DataImportHeaders.JOB_EXECUTION_ID);

    String producerName = eventType + "_Producer";
    log.debug("sendEventToKafka:: Starting to send event to Kafka for eventType: {}, "
              + "jobExecutionId: {}, recordId: {} and chunkId: {}", eventType, jobExecutionId, recordId, chunkId);

    KafkaProducer<String, String> producer = createProducer(eventType, kafkaConfig);
    return producer.send(record)
      .eventually(producer::close)
      .map(true)
      .onSuccess(x -> logSendingSucceeded(eventType, jobExecutionId, chunkId, recordId))
      .recover(err -> handleKafkaPublishingErrors(eventPayload, producerName, eventType, err));
  }

  public static String extractRecordId(List<KafkaHeader> kafkaHeaders) {
    return extractHeader(kafkaHeaders, DataImportHeaders.RECORD_ID);
  }

  public static String extractJobExecutionId(List<KafkaHeader> kafkaHeaders) {
    return extractHeader(kafkaHeaders, DataImportHeaders.JOB_EXECUTION_ID);
  }

  public static KafkaProducerRecord<String, String> createProducerRecord(Event event, String key, String topicName,
                                                                         List<KafkaHeader> kafkaHeaders) {
    KafkaProducerRecord<String, String> record =
      new KafkaProducerRecordBuilder<String, Object>(event.getEventMetadata().getTenantId())
        .key(key)
        .value(event)
        .topic(topicName)
        .build();

    record.addHeaders(kafkaHeaders);
    return record;
  }

  public static String createTopicName(String eventType, String tenantId, KafkaConfig kafkaConfig) {
    return KafkaTopicNameHelper.formatTopicName(kafkaConfig.getEnvId(), KafkaTopicNameHelper.getDefaultNameSpace(),
      tenantId, eventType);
  }

  public static Event createEvent(String eventPayload, String eventType, String tenantId) {
    return new Event()
      .withId(UUID.randomUUID().toString())
      .withEventType(eventType)
      .withEventPayload(eventPayload)
      .withEventMetadata(new EventMetadata()
        .withTenantId(tenantId)
        .withEventTTL(1)
        .withPublishedBy(constructModuleName()));
  }

  public static String constructModuleName() {
    // PomReaderUtil.INSTANCE fails in unit tests: "IOException: Can't read module name - Model is empty!"
    return ModuleName.getModuleName().replace("_", "-") + "-" + ModuleName.getModuleVersion();
  }

  public static KafkaProducer<String, String> createProducer(String eventType, KafkaConfig kafkaConfig) {
    return new SimpleKafkaProducerManager(Vertx.currentContext().owner(), kafkaConfig).createShared(eventType);
  }

  static <T> Future<T> handleKafkaPublishingErrors(
    String eventPayload, String producerName, String eventType, Throwable cause) {

    var err = wrapKafkaException(eventPayload, cause);
    log.warn("{} write error for event {}:", producerName, eventType, err);
    return Future.failedFuture(err);
  }

  private static void logSendingSucceeded(String eventType, String jobExecutionId, String chunkId, String recordId) {
    if (recordId == null) {
      log.info("logSendingSucceeded:: Event with type: {} for jobExecutionId: {} and chunkId: {} was sent to kafka",
        eventType, jobExecutionId, chunkId);
    } else {
      log.info("logSendingSucceeded:: Event with type: {} for jobExecutionId: {} and recordId: {} was sent to kafka",
        eventType, jobExecutionId, recordId);
    }
  }

  private static String extractHeader(List<KafkaHeader> kafkaHeaders, String headerName) {
    return kafkaHeaders.stream()
      .filter(header -> header.key().equals(headerName))
      .findFirst()
      .map(header -> header.value().toString())
      .orElse(null);
  }

  private static Throwable wrapKafkaException(String eventPayload, Throwable cause) {
    if (!isJsonStringContainsField(eventPayload, RECORDS)) {
      return cause;
    }
    RecordCollection recordCollection = Json.decodeValue(eventPayload, RecordCollection.class);
    return new RecordsPublishingException(cause.getMessage(), recordCollection.getRecords());
  }

  private static boolean isJsonStringContainsField(String jsonString, String fieldName) {
    try {
      return new JsonObject(jsonString).containsKey(fieldName);
    } catch (Exception e) {
      return false;
    }
  }
}
