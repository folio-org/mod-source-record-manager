package org.folio.verticle.consumers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.services.mappers.processor.MappingParametersProviderTest.SYSTEM_USER_ENABLED;
import static org.folio.verticle.VerticleTestSupport.eventWithPayload;
import static org.folio.verticle.VerticleTestSupport.randomJobExecutionIdHeader;
import static org.folio.verticle.VerticleTestSupport.tenantHeader;
import static org.folio.verticle.VerticleTestSupport.toKafkaValue;
import static org.folio.verticle.VerticleTestSupport.tokenHeader;
import static org.folio.verticle.consumers.StoredRecordChunksKafkaHandler.STORED_RECORD_CHUNKS_KAFKA_HANDLER_UUID;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.MessageProducer;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.producer.KafkaHeader;
import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.kafka.AsyncRecordHandler;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JournalRecord.EntityType;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordsBatchResponse;
import org.folio.services.EventProcessedService;
import org.folio.services.JobExecutionService;
import org.folio.services.MappingRuleCache;
import org.folio.services.RecordsPublishingService;
import org.folio.services.entity.MappingRuleCacheKey;
import org.folio.services.journal.BatchableJournalRecord;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class StoredRecordChunksKafkaHandlerTest {

  private static final String MARC_BIB_RECORD_PATH = "src/test/resources/org/folio/rest/record.json";
  private static final String MARC_AUTHORITY_RECORD_PATH = "src/test/resources/org/folio/rest/marcAuthorityRecord.json";
  private static final String MARC_HOLDING_RECORD_PATH = "src/test/resources/org/folio/rest/marcHoldingRecord.json";
  private static final String EDIFACT_RECORD_PATH = "src/test/resources/org/folio/rest/edifactRecord.json";
  private static final String MAPPING_RULES_PATH = "src/test/resources/org/folio/services/marc_bib_rules.json";
  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";

  private static JsonObject mappingRules;
  private final Vertx vertx = JournalUtil.registerCodecs(Vertx.vertx());
  @Mock
  private RecordsPublishingService recordsPublishingService;
  @Mock
  private KafkaConsumerRecord<String, byte[]> kafkaRecord;
  @Mock
  private EventProcessedService eventProcessedService;
  @Mock
  private MappingRuleCache mappingRuleCache;
  @Mock
  private JobExecutionService jobExecutionService;
  @Mock
  private MessageProducer<Collection<BatchableJournalRecord>> messageProducer;
  private AsyncRecordHandler<String, byte[]> storedRecordChunksKafkaHandler;

  @BeforeAll
  static void setUpClass() throws IOException {
    mappingRules = new JsonObject(TestResources.readString(MAPPING_RULES_PATH));
  }

  @BeforeEach
  void setUp() {
    storedRecordChunksKafkaHandler =
      new StoredRecordChunksKafkaHandler(recordsPublishingService, eventProcessedService, jobExecutionService,
        mappingRuleCache, vertx);
    ReflectionTestUtils.setField(storedRecordChunksKafkaHandler, "journalRecordProducer", messageProducer);
  }

  @AfterEach
  void clearSystemUserProperty() {
    System.clearProperty(SYSTEM_USER_ENABLED);
  }

  @Test
  @DisplayName("should not handle event when a duplicate event comes")
  void shouldNotHandleEvent_whenEventIsDuplicate() {
    // given
    Event event = eventWithRecords(List.of(new Record()));
    when(kafkaRecord.value()).thenReturn(toKafkaValue(event));
    when(kafkaRecord.headers()).thenReturn(List.of(tenantHeader(TENANT_ID)));
    when(eventProcessedService.collectData(STORED_RECORD_CHUNKS_KAFKA_HANDLER_UUID, event.getId(), TENANT_ID))
      .thenReturn(Future.failedFuture(new DuplicateEventException("Constraint Violation Occurs")));
    when(jobExecutionService.getJobExecutionById(any(), any()))
      .thenReturn(Future.succeededFuture(Optional.of(new JobExecution())));

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    verifyNoRecordsPublished();
    assertThat(future.failed()).isTrue();
    assertThat(future.cause()).isInstanceOf(DuplicateEventException.class);
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("savedRecords")
  @DisplayName("should write saved records info to import journal")
  void shouldWriteSavedRecordsInfoToImportJournal_whenRecordsAreSaved(String recordPath, EntityType entityType)
    throws IOException {
    // given
    stubJobExecutionFound();
    stubSavedRecords(recordPath, tokenHeaders());
    stubMappingRules(entityType, mappingRules);
    stubPublishing();

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.succeeded()).isTrue();
    verify(messageProducer, times(1)).write(any());
    verify(recordsPublishingService).sendEventsWithRecords(anyList(), anyString(),
      argThat(params -> StringUtils.isNotEmpty(params.getToken())), anyString(), any());
  }

  @Test
  @DisplayName("should write saved records info to import journal with empty token when system user is disabled")
  void shouldWriteSavedRecordsInfoWithEmptyToken_whenSystemUserIsDisabled() throws IOException {
    // given
    System.setProperty(SYSTEM_USER_ENABLED, "false");
    stubJobExecutionFound();
    stubSavedRecords(MARC_BIB_RECORD_PATH, tokenHeaders());
    stubMappingRules(EntityType.MARC_BIBLIOGRAPHIC, mappingRules);
    stubPublishing();

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.succeeded()).isTrue();
    verify(messageProducer, times(1)).write(any());
    verify(recordsPublishingService).sendEventsWithRecords(anyList(), anyString(),
      argThat(params -> StringUtils.isEmpty(params.getToken())), anyString(), any());
  }

  @Test
  @DisplayName("should write saved MARC authority records info to import journal when title field tag is absent")
  void shouldWriteSavedMarcAuthorityRecordsInfo_whenTitleFieldTagIsAbsent() throws IOException {
    // given
    JsonObject mappingRulesCopy = mappingRules.copy();
    mappingRulesCopy.remove("245");
    stubJobExecutionFound();
    stubSavedRecords(MARC_AUTHORITY_RECORD_PATH, headersWithoutToken());
    stubMappingRules(EntityType.MARC_AUTHORITY, mappingRulesCopy);
    stubPublishing();

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.succeeded()).isTrue();
    verify(messageProducer, times(1)).write(any());
  }

  @Test
  @DisplayName("should return failed future when records list is empty")
  void shouldReturnFailedFuture_whenRecordsListIsEmpty() {
    // given
    stubJobExecutionFound();
    stubNewEvent(eventWithRecords(List.of()), headersWithoutToken());

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.failed()).isTrue();
  }

  @Test
  @DisplayName("should return failed future when mapping rule cache returns failure")
  void shouldReturnFailedFuture_whenMappingRuleCacheFails() throws IOException {
    // given
    stubJobExecutionFound();
    stubSavedRecords(EDIFACT_RECORD_PATH, headersWithoutToken());
    when(mappingRuleCache.get(new MappingRuleCacheKey(TENANT_ID, EntityType.EDIFACT)))
      .thenReturn(Future.failedFuture(new Exception()));

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.failed()).isTrue();
  }

  @Test
  @DisplayName("should return failed future when job execution id is empty")
  void shouldReturnFailedFuture_whenJobExecutionIdIsEmpty() {
    // given
    when(kafkaRecord.headers()).thenReturn(List.of(tenantHeader(TENANT_ID)));
    when(jobExecutionService.getJobExecutionById(any(), any())).thenReturn(Future.succeededFuture(Optional.empty()));

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    assertThat(future.failed()).isTrue();
  }

  @Test
  @DisplayName("should not handle event when job execution was cancelled")
  void shouldNotHandleEvent_whenJobExecutionWasCancelled() {
    // given
    when(kafkaRecord.headers()).thenReturn(List.of(tenantHeader(TENANT_ID)));
    when(jobExecutionService.getJobExecutionById(any(), any())).thenReturn(
      Future.succeededFuture(Optional.of(new JobExecution().withStatus(JobExecution.Status.CANCELLED))));

    // when
    Future<String> future = storedRecordChunksKafkaHandler.handle(kafkaRecord);

    // then
    verifyNoRecordsPublished();
    assertThat(future.succeeded()).isTrue();
  }

  private static Stream<Arguments> savedRecords() {
    return Stream.of(
      arguments(MARC_BIB_RECORD_PATH, EntityType.MARC_BIBLIOGRAPHIC),
      arguments(MARC_HOLDING_RECORD_PATH, EntityType.MARC_HOLDINGS),
      arguments(MARC_AUTHORITY_RECORD_PATH, EntityType.MARC_AUTHORITY),
      arguments(EDIFACT_RECORD_PATH, EntityType.EDIFACT));
  }

  private static Event eventWithRecords(List<Record> records) {
    return eventWithPayload(new RecordsBatchResponse().withRecords(records).withTotalRecords(1));
  }

  private static List<KafkaHeader> tokenHeaders() {
    return List.of(tenantHeader(TENANT_ID), tokenHeader(TOKEN), randomJobExecutionIdHeader());
  }

  private static List<KafkaHeader> headersWithoutToken() {
    return List.of(tenantHeader(TENANT_ID), randomJobExecutionIdHeader());
  }

  private void stubJobExecutionFound() {
    when(jobExecutionService.getJobExecutionById(anyString(), anyString()))
      .thenReturn(Future.succeededFuture(Optional.of(new JobExecution())));
  }

  private void stubNewEvent(Event event, List<KafkaHeader> headers) {
    when(kafkaRecord.value()).thenReturn(toKafkaValue(event));
    when(kafkaRecord.headers()).thenReturn(headers);
    when(eventProcessedService.collectData(STORED_RECORD_CHUNKS_KAFKA_HANDLER_UUID, event.getId(), TENANT_ID))
      .thenReturn(Future.succeededFuture());
  }

  private void stubSavedRecords(String recordPath, List<KafkaHeader> headers)
    throws IOException {
    Record record = Json.decodeValue(TestResources.readString(recordPath), Record.class);
    stubNewEvent(eventWithRecords(List.of(record)), headers);
  }

  private void stubMappingRules(EntityType entityType, JsonObject rules) {
    when(mappingRuleCache.get(new MappingRuleCacheKey(TENANT_ID, entityType)))
      .thenReturn(Future.succeededFuture(Optional.of(rules)));
  }

  private void stubPublishing() {
    when(recordsPublishingService
      .sendEventsWithRecords(anyList(), anyString(), any(ConnectionParams.class), anyString(), any()))
      .thenReturn(Future.succeededFuture(true));
  }

  private void verifyNoRecordsPublished() {
    verify(recordsPublishingService, never()).sendEventsWithRecords(anyList(), anyString(), any(ConnectionParams.class),
      anyString(), any());
  }
}
