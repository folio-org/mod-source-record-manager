package org.folio.verticle.consumers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.DataImportEventTypes.DI_ERROR;
import static org.folio.DataImportEventTypes.DI_INVOICE_CREATED;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.awaitUntil;
import static org.folio.kafka.KafkaTopicNameHelper.getDefaultNameSpace;
import static org.folio.rest.jaxrs.model.EntityType.EDIFACT_INVOICE;
import static org.folio.rest.jaxrs.model.EntityType.INVOICE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.folio.services.journal.InvoiceUtil.FIELD_DESCRIPTION;
import static org.folio.services.journal.InvoiceUtil.FIELD_FOLIO_INVOICE_NO;
import static org.folio.services.journal.InvoiceUtil.FIELD_ID;
import static org.folio.services.journal.InvoiceUtil.FIELD_INVOICE_LINES;
import static org.folio.services.journal.InvoiceUtil.FIELD_INVOICE_LINE_NUMBER;
import static org.folio.services.journal.InvoiceUtil.FIELD_VENDOR_INVOICE_NO;
import static org.folio.services.journal.InvoiceUtil.INVOICE_LINES_ERRORS_KEY;
import static org.folio.services.journal.InvoiceUtil.INVOICE_LINES_KEY;
import static org.folio.verticle.consumers.ImportInvoiceJournalConsumerVerticleMockIT.DI_POST_INVOICE_LINES_SUCCESS_TENANT;
import static org.folio.verticle.consumers.ImportInvoiceJournalConsumerVerticleMockIT.EDIFACT_PARSED_CONTENT;

import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.folio.DataImportEventPayload;
import org.folio.ParsedRecord;
import org.folio.Record;
import org.folio.dao.JobExecutionDaoImpl;
import org.folio.dao.JournalRecordDao;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.services.EventProcessedServiceImpl;
import org.folio.services.journal.JournalServiceImpl;
import org.folio.spring.SpringContextUtil;
import org.folio.support.AbstractIntegrationTest;
import org.folio.verticle.consumers.util.EventTypeHandlerSelector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ImportInvoiceJournalConsumerVerticleIT extends AbstractIntegrationTest {

  private static final String JOB_EXECUTION_UUID = "5105b55a-b9a3-4f76-9402-a5243ea63c95";
  private final String invoiceId = UUID.randomUUID().toString();
  private final JsonObject invoiceJson = new JsonObject()
    .put(FIELD_ID, invoiceId)
    .put(FIELD_FOLIO_INVOICE_NO, "228D126")
    .put(FIELD_VENDOR_INVOICE_NO, "0704159");
  private final JsonObject invoiceLinesJson = new JsonObject()
    .put(FIELD_INVOICE_LINES, new JsonArray()
      .add(new JsonObject()
        .put(FIELD_ID, UUID.randomUUID().toString())
        .put(FIELD_DESCRIPTION, "Some description")
        .put(FIELD_INVOICE_LINE_NUMBER, "1")
        .put("invoiceId", invoiceId))
      .add(new JsonObject()
        .put(FIELD_ID, UUID.randomUUID().toString())
        .put(FIELD_DESCRIPTION, "Some description 2")
        .put(FIELD_INVOICE_LINE_NUMBER, "2")
        .put("invoiceId", invoiceId))
      .add(new JsonObject()
        .put(FIELD_ID, UUID.randomUUID().toString())
        .put(FIELD_DESCRIPTION, "Some description 3")
        .put(FIELD_INVOICE_LINE_NUMBER, "3")
        .put("invoiceId", invoiceId)))
    .put("totalRecords", 3);
  @Autowired
  private JobExecutionDaoImpl jobExecutionDao;
  @Autowired
  private EventProcessedServiceImpl eventProcessedService;
  @Autowired
  private JournalServiceImpl journalService;
  @Autowired
  private JournalRecordDao journalRecordDao;
  @Autowired
  private EventTypeHandlerSelector eventTypeHandlerSelector;
  private DataImportJournalKafkaHandler dataImportJournalKafkaHandler;
  private JobExecution jobExecution;
  private ProfileSnapshotWrapper profileSnapshotWrapper;

  @BeforeEach
  void setUp() {
    SpringContextUtil.autowireDependenciesFromFirstContext(this, vertx);
    jobExecution = new JobExecution()
      .withId(JOB_EXECUTION_UUID)
      .withHrId(1000)
      .withParentJobId(JOB_EXECUTION_UUID)
      .withSubordinationType(JobExecution.SubordinationType.PARENT_SINGLE)
      .withStatus(JobExecution.Status.NEW)
      .withUiStatus(JobExecution.UiStatus.INITIALIZATION)
      .withSourcePath("importMarc.mrc")
      .withStartedDate(new Date())
      .withJobProfileInfo(new JobProfileInfo().withId(UUID.randomUUID().toString()).withName("Marc jobs profile"))
      .withUserId(UUID.randomUUID().toString());
    profileSnapshotWrapper = new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withProfileId(profiles.jobProfile.getId())
      .withContentType(JOB_PROFILE);
    dataImportJournalKafkaHandler =
      new DataImportJournalKafkaHandler(eventProcessedService, eventTypeHandlerSelector, journalService);
    await(jobExecutionDao.save(jobExecution, TENANT_ID));
  }

  @DisplayName("should save error journal records when invoice error event is handled")
  @Test
  void shouldSaveErrorJournalRecords_whenInvoiceErrorEventHandled() {
    // given
    HashMap<String, String> payloadContext = invoiceContext(invoiceLinesJson);
    payloadContext.put(INVOICE_LINES_ERRORS_KEY,
      Json.encode(new JsonObject().put("3", "EventProcessingException: Error during invoice lines creation")));

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withTenant(DI_POST_INVOICE_LINES_SUCCESS_TENANT)
      .withJobExecutionId(jobExecution.getId())
      .withToken(TOKEN)
      .withContext(payloadContext)
      .withProfileSnapshot(profileSnapshotWrapper)
      .withEventsChain(List.of(DI_INVOICE_CREATED.value()));

    // when
    await(dataImportJournalKafkaHandler.handle(buildKafkaConsumerRecord(dataImportEventPayload)));

    // then
    var journalRecords = awaitUntil(
      () -> journalRecordDao.getByJobExecutionId(jobExecution.getId(), "action_type", "asc", TENANT_ID),
      records -> !records.isEmpty(), EVENT_TIMEOUT);
    assertThat(journalRecords)
      .extracting(JournalRecord::getActionStatus)
      .contains(JournalRecord.ActionStatus.ERROR);
  }

  private KafkaConsumerRecord<String, byte[]> buildKafkaConsumerRecord(DataImportEventPayload record) {
    String topic =
      KafkaTopicNameHelper.formatTopicName("folio", getDefaultNameSpace(), TENANT_ID, record.getEventType());
    Event event = new Event()
      .withId(UUID.randomUUID().toString())
      .withEventPayload(Json.encode(record));
    ConsumerRecord<String, byte[]> consumerRecord = buildConsumerRecordAsByteArray(topic, event);
    return new KafkaConsumerRecordImpl<>(consumerRecord);
  }

  private HashMap<String, String> invoiceContext(JsonObject invoiceLines) {
    HashMap<String, String> payloadContext = new HashMap<>();
    Record record = new Record()
      .withId(UUID.randomUUID().toString())
      .withOrder(0)
      .withParsedRecord(new ParsedRecord().withContent(EDIFACT_PARSED_CONTENT));
    payloadContext.put(EDIFACT_INVOICE.value(), Json.encode(record));
    payloadContext.put(INVOICE.value(), Json.encode(invoiceJson));
    payloadContext.put(INVOICE_LINES_KEY, Json.encode(invoiceLines));
    return payloadContext;
  }
}
