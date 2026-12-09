package org.folio.services;

import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_RAW_RECORDS_CHUNK_READ;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.Collections;
import org.folio.kafka.KafkaConsumerWrapper;
import org.folio.services.flowcontrol.RawRecordsFlowControlServiceImpl;
import org.folio.verticle.consumers.consumerstorage.KafkaConsumersStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class RawRecordsFlowControlServiceImplTest {

  private static final String TENANT_ID = "diku";

  @Mock
  private KafkaConsumersStorage kafkaConsumersStorage;

  @InjectMocks
  private RawRecordsFlowControlServiceImpl service;

  @BeforeEach
  void setUp() {
    ReflectionTestUtils.setField(service, "enableFlowControl", true);
  }

  @DisplayName("should not interact with consumers when flow control is disabled")
  @Test
  void shouldNotTouchConsumers_whenFlowControlIsDisabled() {
    // given
    ReflectionTestUtils.setField(service, "enableFlowControl", false);
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 1);
    ReflectionTestUtils.setField(service, "recordsThreshold", 5);

    // when
    service.trackChunkReceivedEvent(TENANT_ID, 10);
    service.trackChunkDuplicateEvent(TENANT_ID, 10);
    service.trackRecordCompleteEvent(TENANT_ID, 0);
    service.triggerNextChunksFetch(TENANT_ID);

    // then
    // 1.firstly we receive 10 simultaneous records, so should pause consumers
    // 2.after it we recognize that these 10 records were duplicates, so should resume consumers
    // 3.after it receive 1 complete event that it less than 5 threshold, so should resume if not already resumed
    // But flow control feature is disabled, so we should no do all these actions
    verifyNoInteractions(kafkaConsumersStorage);
  }

  @DisplayName("should not pause consumers when max simultaneous chunks is not exceeded")
  @Test
  void shouldNotPause_whenMaxSimultaneousChunksNotExceeded() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 1);

    // when
    service.increaseCounterInDb(TENANT_ID, 25);
    service.trackChunkReceivedEvent(TENANT_ID, 50);

    // then
    verifyNoMoreInteractions(kafkaConsumersStorage);
  }

  @DisplayName("should fetch when remaining records drop below threshold")
  @Test
  void shouldFetch_whenStateDropsBelowThreshold() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 1);
    ReflectionTestUtils.setField(service, "recordsThreshold", 25);
    KafkaConsumerWrapper<String, String> consumerWrapper = mockConsumer();
    when(consumerWrapper.getId()).thenReturn(1);
    when(consumerWrapper.demand()).thenReturn(0L); // 0 means consumer already paused

    // when
    service.trackChunkReceivedEvent(TENANT_ID, 50);
    givenRawRecordsConsumer(consumerWrapper);
    service.trackRecordCompleteEvent(TENANT_ID, 26);

    // then
    // 24 low than threshold 25
    verify(kafkaConsumersStorage).getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value());
    verify(consumerWrapper).fetch(1L);
  }

  @DisplayName("should fetch when state stays unchanged between two resets")
  @Test
  void shouldFetch_whenStateIsUnchangedBetweenResets() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 1);
    ReflectionTestUtils.setField(service, "recordsThreshold", 25);
    service.trackChunkReceivedEvent(TENANT_ID, 50);
    KafkaConsumerWrapper<String, String> consumerWrapper = mockConsumer();
    when(consumerWrapper.demand()).thenReturn(1L); // > 0 means that consumer running
    givenRawRecordsConsumer(consumerWrapper);

    // when
    service.resetState();
    service.resetState();

    // then
    // 30 rec doesn't exceed max 50, after complete event 29 not less than 25 threshold, - so no any interaction with
    // consumers storage
    verify(consumerWrapper).fetch(1L);
  }

  @DisplayName("should not resume when threshold is reached and consumer is already running")
  @Test
  void shouldNotResume_whenConsumerIsAlreadyRunning() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 10);
    ReflectionTestUtils.setField(service, "recordsThreshold", 5);
    KafkaConsumerWrapper<String, String> consumerWrapper = mockConsumer();
    when(consumerWrapper.demand()).thenReturn(1L); // > 0 means that consumer running
    givenRawRecordsConsumer(consumerWrapper);
    service.increaseCounterInDb(TENANT_ID, 10);

    // when
    service.trackRecordCompleteEvent(TENANT_ID, 6);

    // then
    // after record complete event, current value 4 less than resume threshold, need to resume if paused (in our case
    // consumer running)
    verify(kafkaConsumersStorage).getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value());
    verify(consumerWrapper, never()).resume();
  }

  @DisplayName("should fetch when threshold is reached and consumer is paused")
  @Test
  void shouldFetch_whenThresholdReachedAndConsumerIsPaused() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 10);
    ReflectionTestUtils.setField(service, "recordsThreshold", 5);
    KafkaConsumerWrapper<String, String> consumerWrapper = mockConsumer();
    when(consumerWrapper.demand()).thenReturn(0L); // 0 means consumer already paused
    givenRawRecordsConsumer(consumerWrapper);
    service.increaseCounterInDb(TENANT_ID, 10);

    // when
    service.trackRecordCompleteEvent(TENANT_ID, 6);

    // then
    // after record complete event, current value 4 less than resume threshold, need to resume consumer
    verify(kafkaConsumersStorage).getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value());
    verify(consumerWrapper).fetch(10L);
  }

  @DisplayName("should fetch next chunk when duplicate events compensate received records")
  @Test
  void shouldFetchNextChunk_whenDuplicateEventsCompensateState() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 1);
    ReflectionTestUtils.setField(service, "recordsThreshold", 5);
    KafkaConsumerWrapper<String, String> consumerBeforeResume = mockConsumer();
    when(consumerBeforeResume.getId()).thenReturn(1);
    when(consumerBeforeResume.demand()).thenReturn(0L); // 0 means consumer is paused
    givenRawRecordsConsumer(consumerBeforeResume);

    // when
    service.trackChunkReceivedEvent(TENANT_ID, 50);
    service.trackChunkDuplicateEvent(TENANT_ID, 46);

    // then
    // 5 events comes and consumer paused, these events were duplicates and compensate 5 events came and after this
    // consumer resumed
    verify(kafkaConsumersStorage, times(1)).getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value());
    verify(consumerBeforeResume).fetch(1L);
  }

  @DisplayName("should fetch next chunk when fetch is triggered and consumer is paused")
  @Test
  void shouldFetchNextChunk_whenTriggeredAndConsumerIsPaused() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 2);
    KafkaConsumerWrapper<String, String> consumerWrapper = mockConsumer();
    givenRawRecordsConsumer(consumerWrapper);
    when(consumerWrapper.demand()).thenReturn(0L); // 0 means consumer is paused

    // when
    service.triggerNextChunksFetch(TENANT_ID);

    // then
    verify(kafkaConsumersStorage).getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value());
    verify(consumerWrapper).fetch(2);
  }

  @DisplayName("should not fetch next chunk when fetch is triggered and consumer is running")
  @Test
  void shouldNotFetchNextChunk_whenTriggeredAndConsumerIsRunning() {
    // given
    ReflectionTestUtils.setField(service, "maxSimultaneousChunks", 2);
    KafkaConsumerWrapper<String, String> consumerWrapper = mockConsumer();
    givenRawRecordsConsumer(consumerWrapper);
    when(consumerWrapper.demand()).thenReturn(1L); // > 0 means consumer keeps reading chunks

    // when
    service.triggerNextChunksFetch(TENANT_ID);

    // then
    verify(kafkaConsumersStorage).getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value());
    verify(consumerWrapper, never()).fetch(anyLong());
  }

  @SuppressWarnings("unchecked")
  private static KafkaConsumerWrapper<String, String> mockConsumer() {
    return mock(KafkaConsumerWrapper.class);
  }

  private void givenRawRecordsConsumer(KafkaConsumerWrapper<String, String> consumer) {
    when(kafkaConsumersStorage.getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value()))
      .thenReturn(Collections.singletonList(consumer));
  }
}
