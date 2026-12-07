package org.folio.verticle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.observers.TestObserver;
import io.reactivex.rxjava3.processors.UnicastProcessor;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.junit5.VertxExtension;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.rxjava3.kafka.client.consumer.KafkaConsumer;
import io.vertx.rxjava3.kafka.client.consumer.KafkaConsumerRecord;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.kafka.KafkaConfig;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.BatchJournalService;
import org.folio.services.journal.BatchableJournalRecord;
import org.folio.util.JournalEvent;
import org.folio.verticle.consumers.util.EventTypeHandlerSelector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@ExtendWith(VertxExtension.class)
class DataImportJournalBatchConsumerVerticleTest {

  private static final String TENANT_ID = "test-tenant";

  @Mock
  private BatchJournalService batchJournalService;
  @Mock
  private EventTypeHandlerSelector eventTypeHandlerSelector;
  @Mock
  private KafkaConfig kafkaConfig;
  @Captor
  private ArgumentCaptor<List<JournalRecord>> recordsCaptor;
  @Captor
  private ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> offsetsCaptor;

  @InjectMocks
  private DataImportJournalBatchConsumerVerticle verticle;

  @BeforeEach
  void setUp(Vertx vertx) throws Exception {
    MockitoAnnotations.openMocks(this).close();

    FieldUtils.writeField(verticle, "vertx", new io.vertx.rxjava3.core.Vertx(vertx), true);
    FieldUtils.writeField(verticle, "eventTypeHandlerSelector", eventTypeHandlerSelector, true);
    FieldUtils.writeField(verticle, "kafkaConfig", kafkaConfig, true);
  }

  @Test
  @DisplayName("should save journal records with generated id when batch save succeeds")
  void shouldSaveJournalRecords_whenBatchSaveSucceeds() throws Exception {
    // given
    JournalRecord journalRecord = new JournalRecord()
      .withJobExecutionId("job123")
      .withSourceId("source123")
      .withEntityType(JournalRecord.EntityType.INSTANCE)
      .withActionType(JournalRecord.ActionType.CREATE)
      .withActionStatus(JournalRecord.ActionStatus.COMPLETED);
    List<BatchableJournalRecord> records = List.of(new BatchableJournalRecord(journalRecord, TENANT_ID));
    stubSaveBatch(Future.succeededFuture());

    var processor = createProcessor();
    var flowable = processor.onBackpressureBuffer(1000).serialize().replay();
    // subscriber that requests data in advance
    final var testSubscriber = flowable.test(1);

    // when
    final Completable completable = verticle.saveJournalRecords(flowable);
    flowable.connect();
    processor.onNext(Pair.of(Optional.empty(), records));
    processor.onComplete();

    TestObserver<Void> testObserver = completable.test();
    testSubscriber.awaitCount(1);
    assertThat(testObserver.await(2, TimeUnit.SECONDS)).isTrue();

    // then
    verify(batchJournalService).saveBatchWithResponse(recordsCaptor.capture(), eq(TENANT_ID), any());
    JournalRecord savedRecord = recordsCaptor.getValue().getFirst();
    assertThat(savedRecord.getId()).as("JournalRecord ID should be set").isNotNull();
    assertThat(savedRecord.getJobExecutionId()).as("JobExecutionId should match").isEqualTo("job123");
  }

  @Test
  @DisplayName("should commit Kafka offsets when batch save fails")
  void shouldCommitKafkaOffsets_whenBatchSaveFails() throws Exception {
    // given
    JournalRecord journalRecord = new JournalRecord()
      .withJobExecutionId("job456")
      .withSourceId("source456")
      .withEntityType(JournalRecord.EntityType.HOLDINGS)
      .withActionType(JournalRecord.ActionType.UPDATE);
    final List<BatchableJournalRecord> records = List.of(new BatchableJournalRecord(journalRecord, TENANT_ID));

    final var vertxConsumerMock = mockKafkaConsumer();
    stubSaveBatch(Future.failedFuture(new RuntimeException("Database error")));

    var processor = createProcessor();
    var flowable = processor.onBackpressureBuffer(1000).serialize().replay();

    var bundle = createBundle();

    // when
    final Completable completable = verticle.saveJournalRecords(flowable);
    flowable.connect();
    processor.onNext(Pair.of(Optional.of(bundle), records));
    processor.onComplete();

    TestObserver<Void> testObserver = completable.test();
    assertThat(testObserver.await(2, TimeUnit.SECONDS)).isTrue();

    // then
    verify(batchJournalService).saveBatchWithResponse(any(), eq(TENANT_ID), any());
    verify(vertxConsumerMock, timeout(1000)).commit(offsetsCaptor.capture());
    assertThat(offsetsCaptor.getValue().get(new TopicPartition("test-topic", 0)).getOffset())
      .as("Should commit offset 124")
      .isEqualTo(124L);
  }

  private io.vertx.kafka.client.consumer.KafkaConsumer<String, byte[]> mockKafkaConsumer()
    throws IllegalAccessException {
    KafkaConsumer<String, byte[]> kafkaConsumerMock = mock();
    io.vertx.kafka.client.consumer.KafkaConsumer<String, byte[]> vertxConsumerMock = mock();
    when(kafkaConsumerMock.getDelegate()).thenReturn(vertxConsumerMock);
    FieldUtils.writeField(verticle, "kafkaConsumer", kafkaConsumerMock, true);
    return vertxConsumerMock;
  }

  private static DataImportJournalBatchConsumerVerticle.Bundle createBundle() {
    KafkaConsumerRecord<String, byte[]> recordMock = mock();
    when(recordMock.topic()).thenReturn("test-topic");
    when(recordMock.partition()).thenReturn(0);
    when(recordMock.offset()).thenReturn(123L);
    return new DataImportJournalBatchConsumerVerticle.Bundle(recordMock, new JournalEvent(),
      new ConnectionParams(new HashMap<>()));
  }

  private void stubSaveBatch(Future<Void> result) {
    doAnswer(invocation -> {
      Handler<AsyncResult<Void>> handler = invocation.getArgument(2);
      handler.handle(result);
      return null;
    }).when(batchJournalService).saveBatchWithResponse(any(), eq(TENANT_ID), any());
  }

  private static UnicastProcessor<Pair<Optional<DataImportJournalBatchConsumerVerticle.Bundle>,
    Collection<BatchableJournalRecord>>> createProcessor() {
    return UnicastProcessor.create();
  }
}
