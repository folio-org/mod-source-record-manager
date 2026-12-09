package org.folio.verticle.consumers.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.util.DataImportContextKeys.INCOMING_RECORD_ID;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_COMPLETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_HOLDING_MATCHED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_ITEM_MATCHED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_ITEM_UPDATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_MARC_FOR_DELETE_RECEIVED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_MARC_FOR_UPDATE_RECEIVED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ORDER_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ORDER_CREATED_READY_FOR_POST_PROCESSING;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_PENDING_ORDER_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_AUTHORITY_RECORD_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_AUTHORITY_RECORD_DELETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_AUTHORITY_RECORD_NOT_MATCHED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.folio.DataImportEventPayload;
import org.folio.ParsedRecord;
import org.folio.Record;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.JournalRecordService;
import org.folio.services.MappingRuleCache;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalService;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.marc4j.MarcJsonWriter;
import org.marc4j.marc.MarcFactory;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@ExtendWith(VertxExtension.class)
class MarcImportEventsHandlerTest {

  private static final String TEST_TENANT = "tenant";
  private static final String TITLE = "The Journal of ecclesiastical history.";

  private final MarcFactory marcFactory = MarcFactory.newInstance();

  @Captor
  private ArgumentCaptor<JsonArray> journalRecordCaptor;
  @Mock
  private MappingRuleCache mappingRuleCache;
  @Mock
  private JournalService journalService;
  @Mock
  private JournalRecordService journalRecordService;
  private MarcImportEventsHandler handler;

  private AutoCloseable mocks;

  @BeforeEach
  void setUp() {
    mocks = MockitoAnnotations.openMocks(this);
    handler = new MarcImportEventsHandler(mappingRuleCache, journalRecordService);
  }

  @AfterEach
  void tearDown() throws Exception {
    mocks.close();
  }

  @ParameterizedTest
  @CsvSource({"DI_INVENTORY_HOLDING_UPDATED", "DI_INVENTORY_INSTANCE_UPDATED"})
  @DisplayName("should save title when holdings or instance update is completed")
  void shouldSaveTitle_whenInventoryUpdateIsCompleted(DataImportEventTypes updateEvent)
    throws JournalRecordMapperException {
    // given
    stubTitleMappingRules();
    var payload = constructCompletedUpdatePayload(marcRecordWithTitle(TITLE), updateEvent);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    assertThat(captureFirstJournalRecord().getTitle()).isEqualTo(TITLE);
  }

  @Test
  @DisplayName("should save title built from 150 field subfields when authority record is created")
  void shouldSaveTitleFrom150Field_whenAuthorityRecordIsCreated() throws JournalRecordMapperException {
    // given
    stubMappingRules(new JsonObject());
    var marcRecord = marcFactory.newRecord();
    var expectedTitleStart = "Title start";
    var expectedTitleEnd = "title end";
    marcRecord.addVariableField(marcFactory.newDataField("035", '0', '0', "a", "35488"));
    marcRecord.addVariableField(
      marcFactory.newDataField("150", '0', '0', "a", expectedTitleStart, "b", expectedTitleEnd));
    var payload = constructAuthorityPayload(marcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getTitle()).isEqualTo(expectedTitleStart + " " + expectedTitleEnd);
  }

  @Test
  @DisplayName("should save title from 150 field when authority record also has non heading fields")
  void shouldSaveTitleFrom150Field_whenAuthorityHasOtherNonHeadingFields() throws JournalRecordMapperException {
    // given
    stubMappingRules(new JsonObject());
    var marcRecord = marcFactory.newRecord();
    var expectedTitleStart = "Title start";
    var expectedTitleEnd = "title end";
    marcRecord.addVariableField(marcFactory.newDataField("035", '0', '0', "a", "35488"));
    marcRecord.addVariableField(
      marcFactory.newDataField("150", '0', '0', "a", expectedTitleStart, "b", expectedTitleEnd));
    var payload = constructAuthorityPayload(marcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getTitle()).isEqualTo(expectedTitleStart + " " + expectedTitleEnd);
  }

  @Test
  @DisplayName("should save title and incoming record id when item is updated")
  void shouldSaveTitleAndSourceId_whenItemIsUpdated() throws JournalRecordMapperException {
    // given
    String incomingRecordId = UUID.randomUUID().toString();
    stubTitleMappingRules();
    var marcRecord = marcRecordWithTitle(TITLE);
    var payload = constructUpdateItemPayload(marcRecord);
    payload.getContext().put(INCOMING_RECORD_ID, incomingRecordId);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getTitle()).isEqualTo(TITLE);
    assertThat(actualJournalRecord.getSourceId()).isEqualTo(incomingRecordId);
  }

  @Test
  @DisplayName("should not save journal record when order is ready and last event is not inventory entity creation")
  void shouldNotSaveJournalRecord_whenOrderReadyAndNoInventoryEntityCreated() throws JournalRecordMapperException {
    // given
    stubMappingRules(new JsonObject());
    var payload = new DataImportEventPayload()
      .withEventType(DI_ORDER_CREATED_READY_FOR_POST_PROCESSING.value())
      .withEventsChain(List.of(DI_PENDING_ORDER_CREATED.value()));

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    verifyNoInteractions(journalService);
  }

  @Test
  @DisplayName("should not update journal records when PO line has error and no order id")
  void shouldNotUpdateJournalRecords_whenPoLineErrorHasNoOrderId() throws JournalRecordMapperException {
    // given
    stubTitleMappingRules();
    var marcRecord = marcRecordWithTitle(TITLE);
    var payload = constructCreateErrorPoLinePayloadWithoutOrderId(marcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    verify(journalRecordService, never()).updateErrorJournalRecordsByOrderIdAndJobExecution(anyString(), anyString(),
      anyString(), anyString());
    assertThat(actualJournalRecord.getTitle()).isNotNull();
  }

  @Test
  @DisplayName("should update journal records when PO line has error and order id")
  void shouldUpdateJournalRecords_whenPoLineErrorHasOrderId() throws JournalRecordMapperException {
    // given
    when(journalRecordService.updateErrorJournalRecordsByOrderIdAndJobExecution(any(String.class), any(String.class),
      any(String.class), eq(TEST_TENANT))).thenReturn(Future.succeededFuture(1));
    stubTitleMappingRules();
    var marcRecord = marcRecordWithTitle(TITLE);
    var payload = constructCreateErrorPoLinePayloadWithOrderId(marcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    verify(journalRecordService, times(1)).updateErrorJournalRecordsByOrderIdAndJobExecution(anyString(), anyString(),
      anyString(), anyString());
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getTitle()).isEqualTo(TITLE);
  }

  @Test
  @DisplayName("should transform PO line error into a single journal record")
  void shouldTransformSingleJournalRecord_whenPoLineErrorHasOrderId(VertxTestContext context) {
    // given
    when(journalRecordService.updateErrorJournalRecordsByOrderIdAndJobExecution(any(String.class), any(String.class),
      any(String.class), eq(TEST_TENANT))).thenReturn(Future.succeededFuture(1));
    stubTitleMappingRules();
    var marcRecord = marcRecordWithTitle(TITLE);
    var payload = constructCreateErrorPoLinePayloadWithOrderId(marcRecord);

    // when
    var future = handler.transform(journalService, payload, TEST_TENANT);

    // then
    future.onComplete(ar -> context.verify(() -> {
      assertThat(ar.succeeded()).isTrue();
      assertThat(ar.result()).hasSize(1);
      var actualJournalRecord = ar.result().stream().findFirst().get();
      assertThat(actualJournalRecord.getTitle()).isEqualTo(TITLE);
      context.completeNow();
    }));
  }

  @Test
  @DisplayName("should build MARC bib journal record when parsed record has empty fields")
  void shouldBuildMarcBibJournalRecord_whenParsedRecordHasEmptyFields(VertxTestContext context) {
    // given
    stubTitleMappingRules();
    var incomingRecord = new Record()
      .withId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord()
        .withContent("{\"fields\":[]}"));
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(incomingRecord));
    payloadContext.put(DataImportContextKeys.ERROR, "The incoming record already contains 999ff$s or 999ff$i field");
    var payload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withEventsChain(List.of())
      .withContext(payloadContext);

    // when
    var future = handler.transform(journalService, payload, TEST_TENANT);

    // then
    future.onComplete(context.succeeding(journalRecords -> context.verify(() -> {
      assertThat(journalRecords).hasSize(1);
      var actualJournalRecord = journalRecords.iterator().next();
      assertThat(actualJournalRecord.getTitle()).isEqualTo(MarcImportEventsHandler.NO_TITLE_MESSAGE);
      assertThat(actualJournalRecord.getEntityType()).isEqualTo(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC);
      assertThat(actualJournalRecord.getActionStatus()).isEqualTo(JournalRecord.ActionStatus.ERROR);
      assertThat(actualJournalRecord.getError()).isNotNull();
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should transform to empty list when there are no journal params")
  void shouldTransformToEmptyList_whenNoJournalParams(VertxTestContext context) {
    // given
    var payload = new DataImportEventPayload()
      .withEventType(DI_COMPLETED.value())
      .withEventsChain(List.of("Test"));

    // when
    var future = handler.transform(journalService, payload, TEST_TENANT);

    // then
    future.onComplete(ar -> context.verify(() -> {
      assertThat(ar.succeeded()).isTrue();
      assertThat(ar.result()).isEmpty();
      context.completeNow();
    }));
  }

  @Test
  @DisplayName("should save three journal records for matched and not matched holdings")
  void shouldSaveThreeJournalRecords_whenHoldingsAreMatchedAndNotMatched() throws JournalRecordMapperException {
    // given
    stubTitleMappingRules();
    var marcRecord = marcRecordWithTitle(TITLE);
    var payload = constructMatchHoldingsPayload(marcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecords = captureJournalRecords();
    assertThat(actualJournalRecords).hasSize(3);
  }

  @Test
  @DisplayName("should save five journal records for matched and not matched items")
  void shouldSaveFiveJournalRecords_whenItemsAreMatchedAndNotMatched() throws JournalRecordMapperException {
    // given
    stubTitleMappingRules();
    var marcRecord = marcRecordWithTitle(TITLE);
    var payload = constructMatchItemsPayload(marcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecords = captureJournalRecords();
    assertThat(actualJournalRecords).hasSize(5);
  }

  @Test
  @DisplayName("should save order title from MARC record according to instance mapping rules")
  void shouldSaveOrderTitle_whenInstanceMappingRulesDefineTitleSubfields()
    throws JournalRecordMapperException {
    // given
    String firstTitleValue = "The Journal";
    String secondTitleValue = "of ecclesiastical history.";
    final String expectedTitle = "The Journal of ecclesiastical history.";
    when(mappingRuleCache.get(any())).thenReturn(Future.succeededFuture(Optional.of(new JsonObject()
      .put("245", JsonArray.of(new JsonObject()
        .put("target", "title")
        .put("subfield", JsonArray.of("a", "b")))))
    ));
    var marcRecord = marcFactory.newRecord();
    marcRecord.addVariableField(marcFactory.newDataField("245", '0', '0', "a", firstTitleValue));
    marcRecord.addVariableField(marcFactory.newDataField("245", '0', '0', "b", secondTitleValue));
    var payload = constructOrderPayload(marcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getTitle()).isEqualTo(expectedTitle);
  }

  @Test
  @DisplayName("should save authority update error record when DI_ERROR follows MARC for update")
  void shouldSaveAuthorityUpdateErrorRecord_whenErrorFollowsMarcForUpdate()
    throws JournalRecordMapperException {
    // given
    stubMappingRules(new JsonObject());
    var marcRecord = marcFactory.newRecord();
    var expectedTitleStart = "Authority Title";
    marcRecord.addVariableField(marcFactory.newDataField("035", '0', '0', "a", "35488"));
    marcRecord.addVariableField(marcFactory.newDataField("150", '0', '0', "a", expectedTitleStart));
    var record = srsRecord(marcRecord);
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_AUTHORITY.value(), Json.encode(record));
    payloadContext.put(DataImportContextKeys.ERROR, "Timeout waiting for connection");
    var payload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withEventsChain(List.of(DI_MARC_FOR_UPDATE_RECEIVED.value()))
      .withContext(payloadContext);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getEntityType()).isEqualTo(JournalRecord.EntityType.MARC_AUTHORITY);
    assertThat(actualJournalRecord.getActionType()).isEqualTo(JournalRecord.ActionType.UPDATE);
    assertThat(actualJournalRecord.getActionStatus()).isEqualTo(JournalRecord.ActionStatus.ERROR);
    assertThat(actualJournalRecord.getTitle()).isEqualTo(expectedTitleStart);
  }

  @Test
  @DisplayName("should save title of the deleted record when authority is deleted")
  void shouldSaveDeletedRecordTitle_whenAuthorityIsDeleted() throws JournalRecordMapperException {
    // given
    stubMappingRules(new JsonObject());
    var incomingMarcRecord = marcFactory.newRecord();
    incomingMarcRecord.addVariableField(marcFactory.newDataField("150", '0', '0', "a", "Heading from the file"));
    var deletedTitle = "Heading of the deleted record";
    var deletedMarcRecord = marcFactory.newRecord();
    deletedMarcRecord.addVariableField(marcFactory.newDataField("150", '0', '0', "a", deletedTitle));
    var payload = constructAuthorityDeletePayload(incomingMarcRecord, deletedMarcRecord);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getEntityType()).isEqualTo(JournalRecord.EntityType.MARC_AUTHORITY);
    assertThat(actualJournalRecord.getActionType()).isEqualTo(JournalRecord.ActionType.DELETE);
    assertThat(actualJournalRecord.getTitle()).isEqualTo(deletedTitle);
  }

  @Test
  @DisplayName("should save incoming title when deleted record is absent")
  void shouldSaveIncomingTitle_whenDeletedRecordIsAbsent()
    throws JournalRecordMapperException {
    // given
    stubMappingRules(new JsonObject());
    var incomingTitle = "Heading from the file";
    var incomingMarcRecord = marcFactory.newRecord();
    incomingMarcRecord.addVariableField(marcFactory.newDataField("150", '0', '0', "a", incomingTitle));
    var payload = constructAuthorityDeletePayload(incomingMarcRecord, null);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var actualJournalRecord = captureFirstJournalRecord();
    assertThat(actualJournalRecord.getActionType()).isEqualTo(JournalRecord.ActionType.DELETE);
    assertThat(actualJournalRecord.getTitle()).isEqualTo(incomingTitle);
  }

  @Test
  @DisplayName("should save non match error records when multiple authorities match during deletion")
  void shouldSaveNonMatchErrorRecords_whenMultipleMatchesDuringDeletion() throws JournalRecordMapperException {
    // given
    stubMappingRules(new JsonObject());
    var incomingTitle = "Heading from the file";
    var incomingMarcRecord = marcFactory.newRecord();
    incomingMarcRecord.addVariableField(marcFactory.newDataField("150", '0', '0', "a", incomingTitle));
    var incomingRecord = srsRecord(incomingMarcRecord);
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_AUTHORITY.value(), Json.encode(incomingRecord));
    payloadContext.put(DataImportContextKeys.ERROR, "Found multiple records matching specified conditions");
    var payload = new DataImportEventPayload()
      .withEventType(DI_ERROR.value())
      .withEventsChain(List.of(DI_MARC_FOR_DELETE_RECEIVED.value(), DI_SRS_MARC_AUTHORITY_RECORD_NOT_MATCHED.value()))
      .withContext(payloadContext);

    // when
    handler.handle(journalService, payload, TEST_TENANT);

    // then
    var journalRecords = captureJournalRecords();
    assertThat(journalRecords).hasSize(2);

    var marcAuthorityRecord = journalRecords.getJsonObject(0).mapTo(JournalRecord.class);
    assertNonMatchError(marcAuthorityRecord, JournalRecord.EntityType.MARC_AUTHORITY);
    assertThat(marcAuthorityRecord.getTitle()).isEqualTo(incomingTitle);

    assertNonMatchError(journalRecords.getJsonObject(1).mapTo(JournalRecord.class),
      JournalRecord.EntityType.AUTHORITY);
  }

  private static void assertNonMatchError(JournalRecord journalRecord, JournalRecord.EntityType entityType) {
    assertThat(journalRecord.getEntityType()).isEqualTo(entityType);
    assertThat(journalRecord.getActionType()).isEqualTo(JournalRecord.ActionType.NON_MATCH);
    assertThat(journalRecord.getActionStatus()).isEqualTo(JournalRecord.ActionStatus.ERROR);
    assertThat(journalRecord.getError()).isNotNull();
  }

  private DataImportEventPayload constructAuthorityDeletePayload(org.marc4j.marc.Record incomingMarcRecord,
                                                                 org.marc4j.marc.Record deletedMarcRecord) {
    var incomingRecord = srsRecord(incomingMarcRecord);

    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_AUTHORITY.value(), Json.encode(incomingRecord));
    if (deletedMarcRecord != null) {
      var deletedRecord = new Record()
        .withId(UUID.randomUUID().toString())
        .withMatchedId(UUID.randomUUID().toString())
        .withParsedRecord(new ParsedRecord().withContent(marcRecordToJsonContent(deletedMarcRecord)));
      payloadContext.put(JournalUtil.DELETED_MARC_AUTHORITY_KEY, Json.encode(deletedRecord));
    }

    return new DataImportEventPayload()
      .withEventType(DI_COMPLETED.value())
      .withEventsChain(List.of(DI_SRS_MARC_AUTHORITY_RECORD_DELETED.value()))
      .withContext(payloadContext);
  }

  private DataImportEventPayload constructMatchHoldingsPayload(org.marc4j.marc.Record marcRecord) {
    var record = srsRecord(marcRecord);
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(record));
    payloadContext.put("HOLDINGS",
      "[{\"instanceId\":\"946c4945-b711-4e67-bfb9-83fa30be6332\",\"hrid\":\"ho001\",\"id\":\"946c4945-b711-4e67-bfb9-"
      + "83fa37be6312\"},{\"instanceId\":\"946c4945-b711-4e67-bfb9-83fa30be6331\",\"hrid\":\"ho002\",\"id\":\"946c4"
      + "945-b111-4e67-bfb9-83fa30be6312\"}]");
    payloadContext.put(DataImportContextKeys.NOT_MATCHED_NUMBER, "3");
    return new DataImportEventPayload()
      .withEventsChain(List.of(DI_INCOMING_MARC_BIB_RECORD_PARSED.value()))
      .withEventType(DI_INVENTORY_HOLDING_MATCHED.value())
      .withContext(payloadContext);
  }

  private DataImportEventPayload constructMatchItemsPayload(org.marc4j.marc.Record marcRecord) {
    var record = srsRecord(marcRecord);
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(record));
    payloadContext.put("HOLDINGS",
      "{\"instanceId\":\"946c4945-b711-4e67-bfb9-83fa30be633c\",\"hrid\":\"ho001\",\"id\":\"946c4945-b711-4e67-bfb9-8"
      + "3fa30be6312\"}");
    payloadContext.put("ITEM",
      "[{\"holdingsRecordId\":\"946c4945-b711-4e67-bfb9-83fa30be633c\",\"hrid\":\"it001\",\"id\":\"946c4945-b711-4e67"
      + "-bfb9-83fa30be4312\"},{\"holdingsRecordId\":\"946c4945-b711-4e67-bfb9-83fa30be633b\",\"hrid\":\"it002\",\"i"
      + "d\":\"946c4945-b711-4e67-bfb9-83fa30be6312\"}]");
    payloadContext.put(DataImportContextKeys.NOT_MATCHED_NUMBER, "5");
    return new DataImportEventPayload()
      .withEventsChain(List.of(DI_INCOMING_MARC_BIB_RECORD_PARSED.value()))
      .withEventType(DI_INVENTORY_ITEM_MATCHED.value())
      .withContext(payloadContext);
  }

  private DataImportEventPayload constructAuthorityPayload(org.marc4j.marc.Record marcRecord) {
    var record = srsRecord(marcRecord);
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_AUTHORITY.value(), Json.encode(record));
    return new DataImportEventPayload()
      .withEventType(DI_SRS_MARC_AUTHORITY_RECORD_CREATED.value())
      .withContext(payloadContext);
  }

  private DataImportEventPayload constructUpdateItemPayload(org.marc4j.marc.Record marcRecord) {
    var record = srsRecord(marcRecord);
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(record));
    return new DataImportEventPayload()
      .withEventsChain(List.of(DI_INVENTORY_ITEM_UPDATED.value(), DI_INVENTORY_ITEM_UPDATED.value()))
      .withEventType(DI_INVENTORY_ITEM_UPDATED.value())
      .withContext(payloadContext);
  }

  private DataImportEventPayload constructCompletedUpdatePayload(org.marc4j.marc.Record marcRecord,
                                                                 DataImportEventTypes updateEvent) {
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(srsRecord(marcRecord)));
    return new DataImportEventPayload()
      .withEventsChain(List.of(updateEvent.value(), updateEvent.value()))
      .withEventType(DI_COMPLETED.value())
      .withContext(payloadContext);
  }

  private DataImportEventPayload constructCreateErrorPoLinePayloadWithoutOrderId(org.marc4j.marc.Record marcRecord) {
    var record = srsRecord(marcRecord);
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(record));
    payloadContext.put(DataImportContextKeys.ERROR, "Testing error");
    return new DataImportEventPayload()
      .withEventsChain(List.of(DI_ORDER_CREATED.value()))
      .withEventType(DI_ERROR.value())
      .withContext(payloadContext);
  }

  private DataImportEventPayload constructOrderPayload(org.marc4j.marc.Record marcRecord) {
    var record = srsRecord(marcRecord)
      .withSnapshotId(UUID.randomUUID().toString());
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(record));
    payloadContext.put("PO_LINE",
      "{\"purchaseOrderId\":\"946c4945-b711-4e67-bfb9-83fa30be633c\", \"titleOrPackage\":\"The Journal\"}");
    return new DataImportEventPayload()
      .withEventsChain(List.of(DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED.value(), DI_ORDER_CREATED.value()))
      .withEventType(DI_COMPLETED.value())
      .withContext(payloadContext)
      .withJobExecutionId(UUID.randomUUID().toString());
  }

  private DataImportEventPayload constructCreateErrorPoLinePayloadWithOrderId(org.marc4j.marc.Record marcRecord) {
    var record = srsRecord(marcRecord)
      .withSnapshotId(UUID.randomUUID().toString());
    HashMap<String, String> payloadContext = new HashMap<>();
    payloadContext.put(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC.value(), Json.encode(record));
    payloadContext.put(DataImportContextKeys.ERROR, "Testing error");
    payloadContext.put("PO_LINE", "{\"purchaseOrderId\":\"946c4945-b711-4e67-bfb9-83fa30be633c\"}");
    return new DataImportEventPayload()
      .withEventsChain(List.of(DI_ORDER_CREATED.value()))
      .withEventType(DI_ERROR.value())
      .withContext(payloadContext)
      .withJobExecutionId(UUID.randomUUID().toString());
  }

  private Record srsRecord(org.marc4j.marc.Record marcRecord) {
    return new Record()
      .withId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord().withContent(marcRecordToJsonContent(marcRecord)));
  }

  private org.marc4j.marc.Record marcRecordWithTitle(String title) {
    var marcRecord = marcFactory.newRecord();
    marcRecord.addVariableField(marcFactory.newDataField("245", '0', '0', "a", title));
    return marcRecord;
  }

  private void stubMappingRules(JsonObject mappingRules) {
    when(mappingRuleCache.get(any())).thenReturn(Future.succeededFuture(Optional.of(mappingRules)));
  }

  private void stubTitleMappingRules() {
    stubMappingRules(new JsonObject()
      .put("245", JsonArray.of(new JsonObject()
        .put("target", "title")
        .put("subfield", JsonArray.of("a")))));
  }

  private JsonArray captureJournalRecords() throws JournalRecordMapperException {
    verify(journalService).saveBatch(journalRecordCaptor.capture(), eq(TEST_TENANT));
    return journalRecordCaptor.getValue();
  }

  private JournalRecord captureFirstJournalRecord() throws JournalRecordMapperException {
    return captureJournalRecords().getJsonObject(0).mapTo(JournalRecord.class);
  }

  private String marcRecordToJsonContent(org.marc4j.marc.Record marcRecord) {
    try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
      MarcJsonWriter jsonWriter = new MarcJsonWriter(os);
      jsonWriter.write(marcRecord);
      return os.toString(StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
