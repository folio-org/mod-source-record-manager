package org.folio.verticle.consumers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.util.DataImportContextKeys.INCOMING_RECORD_ID;
import static org.folio.kafka.KafkaTopicNameHelper.getDefaultNameSpace;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_COMPLETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_HOLDING_UPDATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_INSTANCE_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_BIB_RECORD_MODIFIED;
import static org.folio.rest.jaxrs.model.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.verticle.consumers.DataImportJournalKafkaHandler.DATA_IMPORT_JOURNAL_KAFKA_HANDLER_UUID;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.JournalRecord.ActionStatus;
import org.folio.rest.jaxrs.model.JournalRecord.EntityType;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.EventProcessedService;
import org.folio.services.JournalRecordService;
import org.folio.services.MappingRuleCache;
import org.folio.services.journal.JournalServiceImpl;
import org.folio.support.AbstractIntegrationTest;
import org.folio.verticle.consumers.util.EventTypeHandlerSelector;
import org.folio.verticle.consumers.util.MarcImportEventsHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DataImportJournalConsumerVerticleMockIT extends AbstractIntegrationTest {

  public static final String ENTITY_TYPE_KEY = "entityType";
  public static final String ACTION_TYPE_KEY = "actionType";
  public static final String ACTION_STATUS_KEY = "actionStatus";
  public static final String SOURCE_RECORD_ID_KEY = "sourceId";
  public static final String ENV_KEY = "folio";
  public static final String MAPPING_RULES_PATH = "src/test/resources/org/folio/services/marc_bib_rules.json";
  private final String jobExecutionUuid = "5105b55a-b9a3-4f76-9402-a5243ea63c95";
  private final JobExecution jobExecution = new JobExecution()
    .withId(jobExecutionUuid)
    .withHrId(1000)
    .withParentJobId(jobExecutionUuid)
    .withSubordinationType(JobExecution.SubordinationType.PARENT_SINGLE)
    .withStatus(JobExecution.Status.NEW)
    .withUiStatus(JobExecution.UiStatus.INITIALIZATION)
    .withSourcePath("importMarc.mrc")
    .withJobProfileInfo(new JobProfileInfo().withId(UUID.randomUUID().toString()).withName("Marc jobs profile"))
    .withUserId(UUID.randomUUID().toString());
  private final JsonObject recordJson = new JsonObject()
    .put("id", UUID.randomUUID().toString())
    .put("snapshotId", jobExecutionUuid)
    .put("order", 1);
  @Mock
  private EventProcessedService eventProcessedService;
  @Mock
  private MappingRuleCache mappingRuleCache;
  @Mock
  private JournalRecordService journalRecordService;
  @Mock
  private JournalServiceImpl journalService;
  @Captor
  private ArgumentCaptor<JsonArray> journalRecordCaptor;
  private DataImportJournalKafkaHandler dataImportJournalKafkaHandler;
  private Record sourceRecord;

  @BeforeEach
  void setUp() {
    EventTypeHandlerSelector eventTypeHandlerSelector = new EventTypeHandlerSelector(
      new MarcImportEventsHandler(mappingRuleCache, journalRecordService));
    dataImportJournalKafkaHandler =
      new DataImportJournalKafkaHandler(eventProcessedService, eventTypeHandlerSelector, journalService);
    sourceRecord = Json.decodeValue(TestResources.readString(RECORD_PATH), Record.class);
  }

  @DisplayName("should process event")
  @Test
  void shouldProcessEvent() {
    // given
    stubNewEvent();
    stubMappingRules();
    var payloadContext = new HashMap<String, String>();
    payloadContext.put(INSTANCE.value(), recordJson.encode());
    payloadContext.put(MARC_BIBLIOGRAPHIC.value(), recordJson.encode());

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_INVENTORY_INSTANCE_CREATED.value())
      .withProfileSnapshot(profiles.profileSnapshotWrapperResponse)
      .withCurrentNode(profiles.profileSnapshotWrapperResponse.getChildSnapshotWrappers().getFirst())
      .withJobExecutionId(jobExecution.getId())
      .withContext(payloadContext)
      .withTenant(TENANT_ID)
      .withToken(TOKEN);

    // when
    var jsonArray = handleAndCaptureJournal(dataImportEventPayload, TENANT_ID);

    // then
    assertJournalRecord(jsonArray, EntityType.INSTANCE.value(), ActionType.CREATE, ActionStatus.COMPLETED);
  }

  @DisplayName("should process completed event")
  @Test
  void shouldProcessCompletedEvent() {
    // given
    stubNewEvent();
    stubMappingRules();
    JsonObject holdingsJson = new JsonObject()
      .put("id", UUID.randomUUID().toString())
      .put("snapshotId", jobExecutionUuid)
      .put("order", 1);

    JsonArray multipleHoldings = new JsonArray();
    multipleHoldings.add(holdingsJson);
    var payloadContext = new HashMap<String, String>();
    payloadContext.put(HOLDINGS.value(), String.valueOf(multipleHoldings));
    payloadContext.put(MARC_BIBLIOGRAPHIC.value(), recordJson.encode());

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_COMPLETED.value())
      .withProfileSnapshot(profiles.profileSnapshotWrapperResponse)
      .withCurrentNode(profiles.profileSnapshotWrapperResponse.getChildSnapshotWrappers().getFirst())
      .withJobExecutionId(jobExecution.getId())
      .withContext(payloadContext)
      .withTenant(TENANT_ID)
      .withToken(TOKEN)
      .withEventsChain(List.of(DI_INVENTORY_HOLDING_UPDATED.value()));

    // when
    var jsonArray = handleAndCaptureJournal(dataImportEventPayload, TENANT_ID);

    // then
    assertJournalRecord(jsonArray, HOLDINGS.value(), ActionType.UPDATE, ActionStatus.COMPLETED);
  }

  @DisplayName("should process error event")
  @Test
  void shouldProcessErrorEvent() {
    // given
    stubNewEvent();
    stubMappingRules();
    var payloadContext = new HashMap<String, String>();
    payloadContext.put(INSTANCE.value(), recordJson.encode());
    payloadContext.put(MARC_BIBLIOGRAPHIC.value(), recordJson.encode());
    payloadContext.put(DataImportContextKeys.ERROR, "Error creating inventory Instance.");

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withProfileSnapshot(profiles.profileSnapshotWrapperResponse)
      .withCurrentNode(profiles.profileSnapshotWrapperResponse.getChildSnapshotWrappers().getFirst())
      .withJobExecutionId(jobExecution.getId())
      .withContext(payloadContext)
      .withTenant(TENANT_ID)
      .withToken(TOKEN)
      .withEventsChain(List.of(DI_INVENTORY_INSTANCE_CREATED.value()));

    // when
    var jsonArray = handleAndCaptureJournal(dataImportEventPayload, TENANT_ID);

    // then
    assertJournalRecord(jsonArray, EntityType.INSTANCE.value(), ActionType.CREATE, ActionStatus.ERROR);
  }

  @DisplayName("should process error event as source record error when event chain has no events")
  @Test
  void shouldProcessErrorEventAsSourceRecordError_whenEventChainHasNoEvents() {
    // given
    stubNewEvent();
    stubMappingRules();
    String incomingRecordId = UUID.randomUUID().toString();
    var payloadContext = new HashMap<String, String>();
    payloadContext.put(MARC_BIBLIOGRAPHIC.value(), recordJson.encode());
    payloadContext.put(DataImportContextKeys.ERROR, "java.lang.IllegalStateException: Unsupported Marc record type");
    payloadContext.put(INCOMING_RECORD_ID, incomingRecordId);

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withJobExecutionId(jobExecution.getId())
      .withContext(payloadContext)
      .withTenant(TENANT_ID)
      .withToken(TOKEN);

    // when
    var jsonArray = handleAndCaptureJournal(dataImportEventPayload, TENANT_ID);

    // then
    assertJournalRecord(jsonArray, EntityType.MARC_BIBLIOGRAPHIC.value(), ActionType.CREATE, ActionStatus.ERROR);
    assertThat(jsonArray.getJsonObject(0).getString(SOURCE_RECORD_ID_KEY)).as("Source Record id:")
      .isEqualTo(incomingRecordId);
    assertThat(jsonArray.getJsonObject(0).getString("error")).isNotNull();
  }

  @DisplayName("should fill title on record modified event processing")
  @Test
  void shouldFillTitleOnRecordModifiedEventProcessing() {
    // given
    stubNewEvent();
    stubMappingRules();
    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_SRS_MARC_BIB_RECORD_MODIFIED.value())
      .withJobExecutionId(jobExecution.getId())
      .withTenant(TENANT_ID)
      .withContext(new HashMap<>() {
        {
          put(MARC_BIBLIOGRAPHIC.value(), Json.encode(sourceRecord));
        }
      });

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService).saveBatch(journalRecordCaptor.capture(), eq(TENANT_ID));

    JournalRecord journalRecord = journalRecordCaptor.getValue().getJsonObject(0).mapTo(JournalRecord.class);
    assertThat(journalRecord.getEntityType()).as("Entity Type:").isEqualTo(EntityType.MARC_BIBLIOGRAPHIC);
    assertThat(journalRecord.getActionType()).as("Action Type:").isEqualTo(ActionType.MODIFY);
    assertThat(journalRecord.getActionStatus()).as("Action Status:").isEqualTo(ActionStatus.COMPLETED);
    assertThat(journalRecord.getTitle()).as("Title:").isEqualTo("The Journal of ecclesiastical history.");
  }

  @DisplayName("should not process event when it already processed")
  @Test
  void shouldNotProcessEvent_whenItAlreadyProcessed() {
    // given
    stubDeduplication(Future.failedFuture(new DuplicateEventException("ConstraintViolation occurs")));
    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_INVENTORY_INSTANCE_CREATED.value())
      .withJobExecutionId(jobExecution.getId())
      .withContext(new HashMap<>())
      .withTenant(TENANT_ID);

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    Future<String> future = dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService, never()).saveBatch(any(JsonArray.class), eq(TENANT_ID));
    assertThat(future.succeeded()).isTrue();
  }

  @DisplayName("should fail when error with db occurs")
  @Test
  void shouldFail_whenErrorWithDbOccurs() {
    // given
    stubDeduplication(Future.failedFuture(new PgException("Connection timeout!", "ERROR", "ERROR", "ERROR")));

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_INVENTORY_INSTANCE_CREATED.value())
      .withJobExecutionId(jobExecution.getId())
      .withContext(new HashMap<>())
      .withTenant(TENANT_ID);

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    Future<String> future = dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService, never()).saveBatch(any(JsonArray.class), eq(TENANT_ID));
    assertThat(future.failed()).isTrue();
    assertThat(future.cause()).isInstanceOf(PgException.class);
  }

  private void stubNewEvent() {
    stubDeduplication(Future.succeededFuture());
  }

  private void stubDeduplication(Future<RowSet<Row>> result) {
    when(eventProcessedService.collectData(eq(DATA_IMPORT_JOURNAL_KAFKA_HANDLER_UUID), anyString(), eq(TENANT_ID)))
      .thenReturn(result);
  }

  private void stubMappingRules() {
    var mappingRules = new JsonObject(TestResources.readString(MAPPING_RULES_PATH));
    when(mappingRuleCache.get(any())).thenReturn(Future.succeededFuture(Optional.of(mappingRules)));
  }

  private KafkaConsumerRecord<String, byte[]> buildKafkaConsumerRecord(DataImportEventPayload payload) {
    var topic = KafkaTopicNameHelper.formatTopicName(ENV_KEY, getDefaultNameSpace(), TENANT_ID, payload.getEventType());
    Event event = new Event().withId(UUID.randomUUID().toString()).withEventPayload(Json.encode(payload));
    ConsumerRecord<String, byte[]> consumerRecord = buildConsumerRecordAsByteArray(topic, event);
    return new KafkaConsumerRecordImpl<>(consumerRecord);
  }

  private JsonArray handleAndCaptureJournal(DataImportEventPayload payload, String tenantId) {
    dataImportJournalKafkaHandler.handle(buildKafkaConsumerRecord(payload));
    verify(journalService).saveBatch(journalRecordCaptor.capture(), eq(tenantId));
    return journalRecordCaptor.getValue();
  }

  private static void assertJournalRecord(JsonArray journalRecords, String entityType, ActionType actionType,
                                          ActionStatus actionStatus) {
    var journalRecord = journalRecords.getJsonObject(0);
    assertThat(journalRecord.getString(ENTITY_TYPE_KEY)).as("Entity Type:").isEqualTo(entityType);
    assertThat(journalRecord.getString(ACTION_TYPE_KEY)).as("Action Type:").isEqualTo(actionType.value());
    assertThat(journalRecord.getString(ACTION_STATUS_KEY)).as("Action Status:").isEqualTo(actionStatus.value());
  }
}
