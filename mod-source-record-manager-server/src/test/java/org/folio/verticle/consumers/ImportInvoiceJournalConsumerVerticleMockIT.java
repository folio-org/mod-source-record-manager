package org.folio.verticle.consumers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.DataImportEventTypes.DI_ERROR;
import static org.folio.DataImportEventTypes.DI_INVOICE_CREATED;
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
import static org.folio.services.journal.InvoiceUtil.INVOICE_TITLE;
import static org.folio.verticle.consumers.DataImportJournalKafkaHandler.DATA_IMPORT_JOURNAL_KAFKA_HANDLER_UUID;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.folio.DataImportEventPayload;
import org.folio.ParsedRecord;
import org.folio.Record;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.JournalRecord.ActionStatus;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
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
class ImportInvoiceJournalConsumerVerticleMockIT extends AbstractIntegrationTest {

  public static final String DI_POST_INVOICE_LINES_SUCCESS_TENANT = "di_post_invoice_invoice_lines_success_tenant";
  public static final String ENV_KEY = "folio";
  public static final String ERROR = "error";
  public static final String ACTION_STATUS = "actionStatus";
  public static final String EVENT_ID = UUID.randomUUID().toString();
  static final String EDIFACT_PARSED_CONTENT =
    TestResources.readString("src/test/resources/records/edifact/invoice-parsed.json");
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
        .put("invoiceId", invoiceId)))
    .put("totalRecords", 2);
  @Mock
  private EventProcessedService eventProcessedService;
  @Mock
  private MappingRuleCache mappingRuleCache;
  @Mock
  private JournalRecordService journalRecordService;
  @Mock
  private JournalServiceImpl journalService;
  @Captor
  private ArgumentCaptor<JsonArray> invoiceRecordCaptor;
  private DataImportJournalKafkaHandler dataImportJournalKafkaHandler;
  private ProfileSnapshotWrapper profileSnapshotWrapper;

  @BeforeEach
  void setUp() {
    profileSnapshotWrapper = new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withProfileId(profiles.jobProfile.getId())
      .withContentType(JOB_PROFILE);
    when(eventProcessedService.collectData(DATA_IMPORT_JOURNAL_KAFKA_HANDLER_UUID, EVENT_ID, TENANT_ID))
      .thenReturn(Future.succeededFuture());
    EventTypeHandlerSelector eventTypeHandlerSelector = new EventTypeHandlerSelector(
      new MarcImportEventsHandler(mappingRuleCache, journalRecordService));
    dataImportJournalKafkaHandler =
      new DataImportJournalKafkaHandler(eventProcessedService, eventTypeHandlerSelector, journalService);
  }

  @DisplayName("should process event")
  @Test
  void shouldProcessEvent() {
    // given
    HashMap<String, String> payloadContext = invoiceContext(invoiceLinesJson);

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_INVOICE_CREATED.value())
      .withTenant(DI_POST_INVOICE_LINES_SUCCESS_TENANT)
      .withToken(TOKEN)
      .withContext(payloadContext)
      .withProfileSnapshot(profileSnapshotWrapper);

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService).saveBatch(invoiceRecordCaptor.capture(), anyString());

    JsonArray jsonArray = invoiceRecordCaptor.getValue();
    assertThat(jsonArray.getList()).hasSize(3);
    assertThat(jsonArray.getJsonObject(0).getString("title")).as("Invoice title:").isEqualTo(INVOICE_TITLE);
    assertThat(jsonArray.getJsonObject(1).getString("title")).as("Invoice line 1 -> title:")
      .isEqualTo("Some description");
    assertThat(jsonArray.getJsonObject(2).getString("title")).as("Invoice line 2 -> title:")
      .isEqualTo("Some description 2");
  }

  @DisplayName("should process invoice error event")
  @Test
  void shouldProcessInvoiceErrorEvent() {
    // given
    JsonObject linesWithoutNumbers = invoiceLinesWithoutNumbers();

    HashMap<String, String> payloadContext = invoiceContext(linesWithoutNumbers);
    payloadContext.put(DataImportContextKeys.ERROR, "Some error in invoice.");

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withTenant(DI_POST_INVOICE_LINES_SUCCESS_TENANT)
      .withToken(TOKEN)
      .withContext(payloadContext)
      .withProfileSnapshot(profileSnapshotWrapper)
      .withEventsChain(List.of(DI_INVOICE_CREATED.value()));

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService).saveBatch(invoiceRecordCaptor.capture(), anyString());

    JsonArray jsonArray = invoiceRecordCaptor.getValue();
    assertThat(jsonArray.getList()).hasSize(3);
    assertThat(jsonArray).map(JsonObject.class::cast).allSatisfy(journalRecord -> {
      assertThat(journalRecord.getString(ERROR)).isNotEmpty();
      assertThat(journalRecord.getString(ACTION_STATUS)).isEqualTo(ActionStatus.ERROR.value());
    });
  }

  @DisplayName("should process invoice line error event")
  @Test
  void shouldProcessInvoiceLineErrorEvent() {
    // given
    HashMap<String, String> payloadContext = new HashMap<>();

    Record record = new Record().withId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord().withContent(EDIFACT_PARSED_CONTENT));
    payloadContext.put(EDIFACT_INVOICE.value(), Json.encode(record));

    payloadContext.put(INVOICE.value(), Json.encode(invoiceJson));
    payloadContext.put(INVOICE_LINES_KEY, Json.encode(invoiceLinesJson));
    payloadContext.put(INVOICE_LINES_ERRORS_KEY,
      Json.encode(new JsonObject().put("2", "EventProcessingException: Error during invoice lines creation")));

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withTenant(DI_POST_INVOICE_LINES_SUCCESS_TENANT)
      .withToken(TOKEN)
      .withContext(payloadContext)
      .withProfileSnapshot(profileSnapshotWrapper)
      .withEventsChain(List.of(DI_INVOICE_CREATED.value()));

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService).saveBatch(invoiceRecordCaptor.capture(), anyString());

    JsonArray jsonArray = invoiceRecordCaptor.getValue();
    assertThat(jsonArray.getList()).hasSize(3);
    assertThat(jsonArray.getJsonObject(2).getString(ERROR)).isNotEmpty();
    assertThat(jsonArray.getJsonObject(2).getString(ACTION_STATUS)).as("Invoice line 2:")
      .isEqualTo(ActionStatus.ERROR.value());
  }

  @DisplayName("should process invoice error without invoice line order event")
  @Test
  void shouldProcessInvoiceErrorWithoutInvoiceLineOrderEvent() {
    // given
    HashMap<String, String> payloadContext = new HashMap<>();

    Record record = new Record().withId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord().withContent(EDIFACT_PARSED_CONTENT));
    payloadContext.put(EDIFACT_INVOICE.value(), Json.encode(record));

    payloadContext.put(INVOICE.value(), Json.encode(invoiceJson));
    payloadContext.put(INVOICE_LINES_KEY, Json.encode(invoiceLinesJson));
    payloadContext.put(INVOICE_LINES_ERRORS_KEY,
      Json.encode(new JsonObject().put("2", "EventProcessingException: Error during invoice lines creation")));

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withTenant(DI_POST_INVOICE_LINES_SUCCESS_TENANT)
      .withToken(TOKEN)
      .withContext(payloadContext)
      .withProfileSnapshot(profileSnapshotWrapper)
      .withEventsChain(List.of(DI_INVOICE_CREATED.value()));

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService).saveBatch(invoiceRecordCaptor.capture(), anyString());

    JsonArray jsonArray = invoiceRecordCaptor.getValue();
    assertThat(jsonArray.getList()).hasSize(3);
    assertThat(jsonArray.getJsonObject(2).getString(ERROR)).isNotEmpty();
    assertThat(jsonArray.getJsonObject(2).getString(ACTION_STATUS)).as("Invoice line 2:")
      .isEqualTo(ActionStatus.ERROR.value());
  }

  @DisplayName("should process invoice error without parsed content and with error")
  @Test
  void shouldProcessInvoiceErrorWithoutParsedContentAndWithError() {
    // given
    HashMap<String, String> payloadContext = new HashMap<>();

    Record record = new Record().withId(UUID.randomUUID().toString());
    payloadContext.put(EDIFACT_INVOICE.value(), Json.encode(record));

    payloadContext.put(DataImportContextKeys.ERROR, ERROR);

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withTenant(DI_POST_INVOICE_LINES_SUCCESS_TENANT)
      .withToken(TOKEN)
      .withContext(payloadContext)
      .withProfileSnapshot(profileSnapshotWrapper)
      .withEventsChain(List.of(DI_INVOICE_CREATED.value()));

    // when
    KafkaConsumerRecord<String, byte[]> kafkaConsumerRecord = buildKafkaConsumerRecord(dataImportEventPayload);
    dataImportJournalKafkaHandler.handle(kafkaConsumerRecord);

    // then
    verify(journalService).saveBatch(invoiceRecordCaptor.capture(), anyString());

    JsonArray jsonArray = invoiceRecordCaptor.getValue();
    assertThat(jsonArray.getList()).hasSize(2);
  }

  private KafkaConsumerRecord<String, byte[]> buildKafkaConsumerRecord(DataImportEventPayload record) {
    String topic =
      KafkaTopicNameHelper.formatTopicName(ENV_KEY, getDefaultNameSpace(), TENANT_ID, record.getEventType());
    Event event = new Event().withId(EVENT_ID).withEventPayload(Json.encode(record));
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

  private JsonObject invoiceLinesWithoutNumbers() {
    return new JsonObject()
      .put(FIELD_INVOICE_LINES, new JsonArray()
        .add(invoiceLine("Some description", ""))
        .add(invoiceLine("Some description 2", null)))
      .put("totalRecords", 2);
  }

  private JsonObject invoiceLine(String description, String lineNumber) {
    return new JsonObject()
      .put(FIELD_ID, UUID.randomUUID().toString())
      .put(FIELD_DESCRIPTION, description)
      .put(FIELD_INVOICE_LINE_NUMBER, lineNumber)
      .put("invoiceId", invoiceId);
  }
}
