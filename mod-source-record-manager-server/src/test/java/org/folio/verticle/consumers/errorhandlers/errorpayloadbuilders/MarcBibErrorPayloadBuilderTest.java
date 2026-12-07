package org.folio.verticle.consumers.errorhandlers.errorpayloadbuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.verticle.VerticleTestSupport.okapiParams;
import static org.folio.verticle.VerticleTestSupport.recordFromContext;
import static org.folio.verticle.VerticleTestSupport.recordWithParsedContentFromFile;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.io.IOException;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.MappingRuleCache;
import org.folio.services.entity.MappingRuleCacheKey;
import org.folio.services.exceptions.RawChunkRecordsParsingException;
import org.folio.verticle.consumers.errorhandlers.payloadbuilders.MarcBibDiErrorPayloadBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@ExtendWith(VertxExtension.class)
class MarcBibErrorPayloadBuilderTest {

  private static final String MAPPING_RULES_PATH = "src/test/resources/org/folio/services/marc_bib_rules.json";
  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";
  private static final String JOB_EXECUTION_ID = UUID.randomUUID().toString();
  private static final String PARSED_RECORD_PATH =
    "src/test/resources/org/folio/services/afterprocessing/parsedRecord.json";
  private static final String LARGE_PAYLOAD_ERROR_MESSAGE = "Record size is greater that MAX_REQUEST_SIZE";
  private static final String FIELD_999FF_EXISTS_ERROR_MESSAGE =
    "Incoming record already contains 999ff$s or 999ff$i field";
  private static final String FIELDS_KEY = "fields";

  @Mock
  private MappingRuleCache mappingRuleCache;

  @InjectMocks
  private MarcBibDiErrorPayloadBuilder payloadBuilder;

  @BeforeEach
  void setUp() {
    MockitoAnnotations.openMocks(this);
  }

  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({"MARC_BIB, true", "EDIFACT, false"})
  @DisplayName("should be eligible only for MARC bibliographic records")
  void shouldCheckEligibility_whenRecordTypeIsGiven(Record.RecordType recordType, boolean expected) {
    // when
    boolean eligible = payloadBuilder.isEligible(recordType);

    // then
    assertThat(eligible).isEqualTo(expected);
  }

  @Test
  @DisplayName("should build error payload with parsed record when mapping rules are found")
  void shouldBuildPayloadWithParsedRecord_whenMappingRulesAreFound(VertxTestContext context) throws IOException {
    // given
    Record marcBibRecord = marcBibRecordFromFile();
    stubMappingRules(marcBibRecord, Optional.of(mappingRules()));

    // when
    Future<DataImportEventPayload> future = buildTooLargeEventPayload(marcBibRecord);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext()).containsKey(DataImportContextKeys.ERROR);
      assertThat(recordFromContext(result, EntityType.MARC_BIBLIOGRAPHIC).getParsedRecord()).isNotNull();
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should build error payload without parsed record when no mapping rules are found")
  void shouldBuildPayloadWithoutParsedRecord_whenNoMappingRulesAreFound(VertxTestContext context)
    throws IOException {
    // given
    Record marcBibRecord = marcBibRecordFromFile();
    stubMappingRules(marcBibRecord, Optional.empty());

    // when
    Future<DataImportEventPayload> future = buildTooLargeEventPayload(marcBibRecord);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext()).containsKey(DataImportContextKeys.ERROR);
      assertThat(recordFromContext(result, EntityType.MARC_BIBLIOGRAPHIC).getParsedRecord()).isNull();
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should build error payload with empty fields when record has no parsed content")
  void shouldBuildPayloadWithEmptyFields_whenRecordHasNoParsedContent(VertxTestContext context) throws IOException {
    // given
    Record marcRecord = new Record().withRecordType(Record.RecordType.MARC_BIB);
    assertThat(marcRecord.getParsedRecord()).isNull();
    stubMappingRules(marcRecord, Optional.of(mappingRules()));

    // when
    Future<DataImportEventPayload> future = payloadBuilder.buildEventPayload(
      new RawChunkRecordsParsingException(FIELD_999FF_EXISTS_ERROR_MESSAGE), okapiParams(TENANT_ID, TOKEN),
      JOB_EXECUTION_ID, marcRecord);

    // then
    future.onComplete(context.succeeding(eventPayload -> context.verify(() -> {
      assertThat(eventPayload.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(eventPayload.getContext()).containsKey(DataImportContextKeys.ERROR);

      Record payloadRecord = recordFromContext(eventPayload, EntityType.MARC_BIBLIOGRAPHIC);
      assertThat(payloadRecord.getParsedRecord()).isNotNull();
      JsonObject parsedContent = new JsonObject(payloadRecord.getParsedRecord().getContent().toString());
      assertThat(parsedContent.containsKey(FIELDS_KEY)).isTrue();
      assertThat(parsedContent.getJsonArray(FIELDS_KEY)).isEmpty();
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should build error payload without parsed record when title is absent in parsed record")
  void shouldBuildPayloadWithoutParsedRecord_whenTitleIsAbsent(VertxTestContext context) throws IOException {
    // given
    Record marcBibRecord = new Record().withRecordType(Record.RecordType.MARC_BIB).withParsedRecord(
      new ParsedRecord().withId(UUID.randomUUID().toString())
        .withContent("{\"leader\":\"01240cas a2200397   4500\",\"fields\":[]}"));
    stubMappingRules(marcBibRecord, Optional.of(mappingRules()));

    // when
    Future<DataImportEventPayload> future = buildTooLargeEventPayload(marcBibRecord);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext()).containsKey(DataImportContextKeys.ERROR);
      assertThat(recordFromContext(result, EntityType.MARC_BIBLIOGRAPHIC).getParsedRecord()).isNull();
      context.completeNow();
    })));
  }

  private void stubMappingRules(Record record, Optional<JsonObject> mappingRules) {
    when(mappingRuleCache.get(new MappingRuleCacheKey(TENANT_ID, record.getRecordType())))
      .thenReturn(Future.succeededFuture(mappingRules));
  }

  private Future<DataImportEventPayload> buildTooLargeEventPayload(Record record) {
    return payloadBuilder.buildEventPayload(new RecordTooLargeException(LARGE_PAYLOAD_ERROR_MESSAGE),
      okapiParams(TENANT_ID, TOKEN), JOB_EXECUTION_ID, record);
  }

  private static JsonObject mappingRules() throws IOException {
    return new JsonObject(TestResources.readString(MAPPING_RULES_PATH));
  }

  private static Record marcBibRecordFromFile() throws IOException {
    return recordWithParsedContentFromFile(Record.RecordType.MARC_BIB, PARSED_RECORD_PATH);
  }
}
