package org.folio.verticle.consumers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.kafka.KafkaTopicNameHelper.getDefaultNameSpace;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.services.mappers.processor.MappingParametersProviderTest.SYSTEM_USER_ENABLED;
import static org.folio.verticle.VerticleTestSupport.toKafkaValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.Event;
import org.folio.services.EventHandlingService;
import org.folio.services.EventProcessedService;
import org.folio.services.exceptions.DeduplicationLookupException;
import org.folio.services.flowcontrol.RawRecordsFlowControlService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DataImportKafkaHandlerMockTest {

  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";
  private static final String KAFKA_ENV = "folio";
  private static final String DI_KAFKA_HANDLER_ID = "6713adda-72ce-11ec-90d6-0242ac120003";
  private static final String EVENT_ID = "c9d09a5e-73ba-11ec-90d6-0242ac120003";

  @Mock
  private EventHandlingService eventHandlingService;
  @Mock
  private EventProcessedService eventProcessedService;
  @Mock
  private RawRecordsFlowControlService flowControlService;
  @InjectMocks
  private DataImportKafkaHandler dataImportKafkaHandler;

  @AfterEach
  void clearSystemUserProperty() {
    System.clearProperty(SYSTEM_USER_ENABLED);
  }

  @Test
  @DisplayName("should skip event handling when DB already contains the handler and event ids")
  void shouldSkipEventHandling_whenEventWasAlreadyProcessed() {
    // given
    stubCollectData(Future.failedFuture(new DuplicateEventException("Constraint Violation Occurs")));
    var kafkaRecord = kafkaRecord(consumerRecord());

    // when
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.succeeded()).isTrue();
    assertThat(future.isComplete()).isTrue();
    verify(eventHandlingService, never()).handle(anyString(), any(ConnectionParams.class));
  }

  @Test
  @DisplayName("should handle event with empty token when system user is disabled")
  void shouldHandleEventWithEmptyToken_whenSystemUserIsDisabled() {
    // given
    System.setProperty(SYSTEM_USER_ENABLED, "false");
    stubSuccessfulHandling();
    var kafkaRecord = kafkaRecord(consumerRecordWithToken());

    // when
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.succeeded()).isTrue();
    assertThat(future.isComplete()).isTrue();
    verify(eventHandlingService, times(1)).handle(anyString(),
      argThat(params -> StringUtils.isEmpty(params.getToken())));
  }

  @Test
  @DisplayName("should handle event with token when event was not processed before")
  void shouldHandleEventWithToken_whenEventWasNotProcessedBefore() {
    // given
    stubSuccessfulHandling();
    var kafkaRecord = kafkaRecord(consumerRecordWithToken());

    // when
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.succeeded()).isTrue();
    assertThat(future.isComplete()).isTrue();
    verify(eventHandlingService, times(1)).handle(anyString(),
      argThat(params -> StringUtils.isNotEmpty(params.getToken())));
  }

  @Test
  @DisplayName("should fail when there is an error with the DB connection")
  void shouldFail_whenDbConnectionFails() {
    // given
    stubCollectData(Future.failedFuture(new SQLException("Connection timeout!")));
    var kafkaRecord = kafkaRecord(consumerRecord());

    // when
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.failed()).isTrue();
    assertThat(future.cause()).isInstanceOf(DeduplicationLookupException.class)
      .hasCauseInstanceOf(SQLException.class);
    assertThat(future.isComplete()).isTrue();
    verify(eventHandlingService, never()).handle(anyString(), any(ConnectionParams.class));
  }

  private void stubCollectData(Future<RowSet<Row>> result) {
    when(eventProcessedService.collectData(DI_KAFKA_HANDLER_ID, EVENT_ID, TENANT_ID)).thenReturn(result);
  }

  private void stubSuccessfulHandling() {
    when(eventHandlingService.handle(anyString(), any(ConnectionParams.class))).thenReturn(Future.succeededFuture());
    stubCollectData(Future.succeededFuture());
  }

  private static ConsumerRecord<String, byte[]> consumerRecord() {
    DataImportEventPayload eventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withJobExecutionId(UUID.randomUUID().toString())
      .withContext(new HashMap<>());
    Event event = new Event()
      .withId(EVENT_ID)
      .withEventType(DI_ERROR.value())
      .withEventPayload(Json.encode(eventPayload));
    String topic =
      KafkaTopicNameHelper.formatTopicName(KAFKA_ENV, getDefaultNameSpace(), TENANT_ID, event.getEventType());
    ConsumerRecord<String, byte[]> consumerRecord = new ConsumerRecord<>(topic, 0, 0, "1", toKafkaValue(event));
    consumerRecord.headers().add(new RecordHeader(XOkapiHeaders.TENANT, TENANT_ID.getBytes()));
    consumerRecord.headers()
      .add(new RecordHeader(DataImportHeaders.RECORD_ID, UUID.randomUUID().toString().getBytes()));
    return consumerRecord;
  }

  private static ConsumerRecord<String, byte[]> consumerRecordWithToken() {
    ConsumerRecord<String, byte[]> consumerRecord = consumerRecord();
    consumerRecord.headers().add(new RecordHeader(XOkapiHeaders.TOKEN, TOKEN.getBytes()));
    return consumerRecord;
  }

  private static KafkaConsumerRecord<String, byte[]> kafkaRecord(ConsumerRecord<String, byte[]> consumerRecord) {
    return new KafkaConsumerRecordImpl<>(consumerRecord);
  }
}
