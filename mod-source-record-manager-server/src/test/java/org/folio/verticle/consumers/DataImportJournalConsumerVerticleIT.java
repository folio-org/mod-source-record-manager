package org.folio.verticle.consumers;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.awaitUntil;
import static org.folio.dataimport.util.DataImportContextKeys.INCOMING_RECORD_ID;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_COMPLETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_HOLDING_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_INSTANCE_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_ITEM_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_BIB_RECORD_MODIFIED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_BIB_RECORD_UPDATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_HOLDING_RECORD_CREATED;
import static org.folio.rest.jaxrs.model.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.folio.ActionProfile;
import org.folio.DataImportEventPayload;
import org.folio.dao.JobExecutionDaoImpl;
import org.folio.dao.JournalRecordDao;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.Record;
import org.folio.spring.SpringContextUtil;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class DataImportJournalConsumerVerticleIT extends AbstractIntegrationTest {

  @Autowired
  private JobExecutionDaoImpl jobExecutionDao;
  @Autowired
  private JournalRecordDao journalRecordDao;

  private JobExecution jobExecution;
  private JsonObject recordJson;

  @BeforeEach
  void setUp() {
    awaitJournalConsumerIdle();
    SpringContextUtil.autowireDependenciesFromFirstContext(this, vertx);
    var jobExecutionId = UUID.randomUUID().toString();
    jobExecution = new JobExecution()
      .withId(jobExecutionId)
      .withHrId(1000)
      .withParentJobId(jobExecutionId)
      .withSubordinationType(JobExecution.SubordinationType.PARENT_SINGLE)
      .withStatus(JobExecution.Status.NEW)
      .withUiStatus(JobExecution.UiStatus.INITIALIZATION)
      .withSourcePath("importMarc.mrc")
      .withStartedDate(new Date())
      .withJobProfileInfo(new JobProfileInfo().withId(UUID.randomUUID().toString()).withName("Marc jobs profile"))
      .withUserId(UUID.randomUUID().toString());
    recordJson = new JsonObject()
      .put("id", UUID.randomUUID().toString())
      .put("snapshotId", jobExecutionId)
      .put("order", 1);
    await(jobExecutionDao.save(jobExecution, TENANT_ID));
  }

  @DisplayName("should save journal record when instance created event is received")
  @Test
  void shouldSaveJournalRecord_whenInstanceCreatedEventReceived() {
    // given
    var payload = payloadWithProfile(DI_INVENTORY_INSTANCE_CREATED.value());

    // when
    sendEvent(prepareEvent(DI_INVENTORY_INSTANCE_CREATED.value(), payload));

    // then
    assertThat(awaitJournalRecords()).isNotEmpty();
  }

  @DisplayName("should save journal record when MARC bib record updated event is received")
  @Test
  void shouldSaveJournalRecord_whenMarcBibRecordUpdatedEventReceived() {
    // given
    var payload = payloadWithProfile(DI_SRS_MARC_BIB_RECORD_UPDATED.value());

    // when
    sendEvent(prepareEvent(DI_SRS_MARC_BIB_RECORD_UPDATED.value(), payload));

    // then
    assertThat(awaitJournalRecords()).isNotEmpty();
  }

  @DisplayName("should save journal record when MARC holdings record created event is received")
  @Test
  void shouldSaveJournalRecord_whenMarcHoldingsRecordCreatedEventReceived() {
    // given
    var payload = payloadWithProfile(DI_SRS_MARC_HOLDING_RECORD_CREATED.value());

    // when
    sendEvent(prepareEvent(DI_SRS_MARC_HOLDING_RECORD_CREATED.value(), payload));

    // then
    assertThat(awaitJournalRecords()).isNotEmpty();
  }

  @DisplayName("should save journal record when completed event is received")
  @Test
  void shouldSaveJournalRecord_whenCompletedEventReceived() {
    // given
    var payload = payload(DI_COMPLETED.value(), Map.of(
      ITEM.value(), new JsonArray().add(recordJson).encode(),
      MARC_BIBLIOGRAPHIC.value(), recordJson.encode()))
      .withProfileSnapshot(actionProfileSnapshot(ActionProfile.FolioRecord.ITEM))
      .withCurrentNode(actionProfileSnapshot(ActionProfile.FolioRecord.ITEM))
      .withEventsChain(List.of(DI_INVENTORY_HOLDING_CREATED.value(), DI_INVENTORY_ITEM_CREATED.value()));

    // when
    sendEvent(prepareEvent(DI_COMPLETED.value(), payload));

    // then
    assertThat(awaitJournalRecords()).isNotEmpty();
  }

  @DisplayName("should save journal record when error event is received")
  @Test
  void shouldSaveJournalRecord_whenErrorEventReceived() {
    // given
    var payload = payload(DI_ERROR.value(), Map.of(
      HOLDINGS.value(), recordJson.encode(),
      MARC_BIBLIOGRAPHIC.value(), recordJson.encode(),
      DataImportContextKeys.ERROR, "java.lang.IllegalArgumentException: Can not handle event payload"))
      .withProfileSnapshot(actionProfileSnapshot(ActionProfile.FolioRecord.HOLDINGS))
      .withCurrentNode(actionProfileSnapshot(ActionProfile.FolioRecord.HOLDINGS))
      .withEventsChain(List.of(DI_INCOMING_MARC_BIB_RECORD_PARSED.value(), DI_INVENTORY_HOLDING_CREATED.value()));

    // when
    sendEvent(prepareEvent(DI_ERROR.value(), payload));

    // then
    assertThat(awaitJournalRecords()).isNotEmpty();
  }

  @DisplayName("should save error journal record when events chain contains incoming MARC bib for order parsed")
  @Test
  void shouldSaveErrorJournalRecord_whenEventsChainContainsIncomingMarcBibForOrderParsed() {
    // given
    var expectedError = "Can not process incoming marc bib for order";
    var payload = payload(DI_ERROR.value(), Map.of(
      MARC_BIBLIOGRAPHIC.value(), recordJson.encode(),
      DataImportContextKeys.ERROR, expectedError))
      .withEventsChain(List.of(DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED.value()));

    // when
    sendEvent(prepareEvent(DI_ERROR.value(), payload));

    // then
    assertThat(awaitJournalRecords()).anySatisfy(journalRecord -> {
      assertMarcBibCreateError(journalRecord);
      assertThat(journalRecord.getError()).isEqualTo(expectedError);
    });
  }

  @DisplayName("should process error event as source record error when events chain is empty")
  @Test
  void shouldProcessErrorEventAsSourceRecordError_whenEventsChainIsEmpty() {
    // given
    var incomingRecordId = UUID.randomUUID().toString();
    var payload = payload(DI_ERROR.value(), Map.of(
      MARC_BIBLIOGRAPHIC.value(), recordJson.encode(),
      DataImportContextKeys.ERROR, "java.lang.IllegalStateException: Unsupported Marc record type",
      INCOMING_RECORD_ID, incomingRecordId));

    // when
    sendEvent(prepareEvent(DI_ERROR.value(), payload));

    // then
    assertThat(awaitJournalRecords()).anySatisfy(journalRecord -> {
      assertMarcBibCreateError(journalRecord);
      assertThat(journalRecord.getSourceId()).isEqualTo(incomingRecordId);
      assertThat(journalRecord.getError()).isNotNull();
    });
  }

  @DisplayName("should fill title when record modified event is processed")
  @Test
  void shouldFillTitle_whenRecordModifiedEventProcessed() {
    // given
    var diRecord = Json.decodeValue(TestResources.readString(RECORD_PATH), Record.class);
    diRecord.setSnapshotId(jobExecution.getId());
    var payload = payload(DI_SRS_MARC_BIB_RECORD_MODIFIED.value(),
      Map.of(MARC_BIBLIOGRAPHIC.value(), Json.encode(diRecord)))
      .withToken(null);

    // when
    sendEvent(prepareEvent(DI_SRS_MARC_BIB_RECORD_MODIFIED.value(), DI_ERROR.value(), payload));

    // then
    assertThat(awaitJournalRecords())
      .filteredOn(journalRecord -> journalRecord.getEntityType() == JournalRecord.EntityType.MARC_BIBLIOGRAPHIC)
      .first()
      .satisfies(journalRecord -> {
        assertThat(journalRecord.getActionType()).isEqualTo(JournalRecord.ActionType.MODIFY);
        assertThat(journalRecord.getActionStatus()).isEqualTo(JournalRecord.ActionStatus.COMPLETED);
        assertThat(journalRecord.getTitle()).isEqualTo("The Journal of ecclesiastical history.");
      });
  }

  @DisplayName("should not process event when it is already processed")
  @Test
  void shouldNotProcessEvent_whenItAlreadyProcessed() {
    // given
    // the context is required: without it random ids are assigned to a stub record,
    // which breaks generating a UUID from the properties of the record
    var payload = payload(DI_INVENTORY_INSTANCE_CREATED.value(), Map.of(
      MARC_BIBLIOGRAPHIC.value(), recordJson.encode(),
      INCOMING_RECORD_ID, UUID.randomUUID().toString()))
      .withToken(null);
    var event = prepareEvent(DI_INVENTORY_INSTANCE_CREATED.value(), payload);

    // when
    sendEvent(event);
    sendEvent(event);

    // then
    awaitJournalRecords();
    awaitJournalConsumerIdle(); // offsets are committed after saving, so the duplicate has been handled too
    assertThat(await(journalRecords())).hasSize(1);
  }

  private DataImportEventPayload payload(String eventType, Map<String, String> context) {
    return new DataImportEventPayload()
      .withEventType(eventType)
      .withJobExecutionId(jobExecution.getId())
      .withContext(new HashMap<>(context))
      .withTenant(TENANT_ID)
      .withToken(TOKEN);
  }

  private DataImportEventPayload payloadWithProfile(String eventType) {
    return payload(eventType, Map.of(
      INSTANCE.value(), recordJson.encode(),
      MARC_BIBLIOGRAPHIC.value(), recordJson.encode()))
      .withProfileSnapshot(profiles.profileSnapshotWrapperResponse)
      .withCurrentNode(profiles.profileSnapshotWrapperResponse.getChildSnapshotWrappers().getFirst());
  }

  private ProfileSnapshotWrapper actionProfileSnapshot(ActionProfile.FolioRecord folioRecord) {
    return new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(ACTION_PROFILE)
      .withContent(JsonObject.mapFrom(new ActionProfile().withFolioRecord(folioRecord)));
  }

  private ProducerRecord<String, String> prepareEvent(String eventType, DataImportEventPayload payload) {
    return prepareEvent(eventType, eventType, payload);
  }

  private ProducerRecord<String, String> prepareEvent(String topicEventType, String eventType,
                                                      DataImportEventPayload payload) {
    var event = new Event()
      .withId(UUID.randomUUID().toString())
      .withEventType(eventType)
      .withEventPayload(Json.encode(payload));
    var producerRecord = new ProducerRecord<>(formatToKafkaTopicName(topicEventType), "key", Json.encode(event));
    producerRecord.headers().add(XOkapiHeaders.TENANT, TENANT_ID.getBytes(UTF_8));
    producerRecord.headers().add(XOkapiHeaders.URL, mockServerUrl().getBytes(UTF_8));
    producerRecord.headers().add(DataImportHeaders.JOB_EXECUTION_ID, jobExecution.getId().getBytes(UTF_8));
    return producerRecord;
  }

  private Future<List<JournalRecord>> journalRecords() {
    return journalRecordDao.getByJobExecutionId(jobExecution.getId(), "action_type", "asc", TENANT_ID);
  }

  private List<JournalRecord> awaitJournalRecords() {
    return awaitUntil(this::journalRecords, records -> !records.isEmpty(), EVENT_TIMEOUT);
  }

  private void assertMarcBibCreateError(JournalRecord journalRecord) {
    assertThat(journalRecord.getEntityType()).isEqualTo(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC);
    assertThat(journalRecord.getActionType()).isEqualTo(JournalRecord.ActionType.CREATE);
    assertThat(journalRecord.getActionStatus()).isEqualTo(JournalRecord.ActionStatus.ERROR);
  }
}
