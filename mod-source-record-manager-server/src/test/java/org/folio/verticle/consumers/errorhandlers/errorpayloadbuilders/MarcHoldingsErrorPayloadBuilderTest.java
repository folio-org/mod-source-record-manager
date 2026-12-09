package org.folio.verticle.consumers.errorhandlers.errorpayloadbuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.verticle.VerticleTestSupport.okapiParams;
import static org.folio.verticle.VerticleTestSupport.recordFromContext;
import static org.folio.verticle.VerticleTestSupport.recordWithParsedContentFromFile;

import io.vertx.core.Future;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.io.IOException;
import java.util.UUID;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.verticle.consumers.errorhandlers.payloadbuilders.MarcHoldingsErrorPayloadBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@ExtendWith(VertxExtension.class)
class MarcHoldingsErrorPayloadBuilderTest {

  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";
  private static final String JOB_EXECUTION_ID = UUID.randomUUID().toString();
  private static final String PARSED_RECORD_PATH =
    "src/test/resources/org/folio/services/afterprocessing/parsedRecord.json";
  private static final String LARGE_PAYLOAD_ERROR_MESSAGE = "Record size is greater that MAX_REQUEST_SIZE";

  private final MarcHoldingsErrorPayloadBuilder payloadBuilder = new MarcHoldingsErrorPayloadBuilder();

  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({"MARC_HOLDING, true", "EDIFACT, false"})
  @DisplayName("should be eligible only for MARC holdings records")
  void shouldCheckEligibility_whenRecordTypeIsGiven(Record.RecordType recordType, boolean expected) {
    // when
    boolean eligible = payloadBuilder.isEligible(recordType);

    // then
    assertThat(eligible).isEqualTo(expected);
  }

  @Test
  @DisplayName("should build error payload when parsed record is read from file")
  void shouldBuildErrorPayload_whenRecordIsTooLarge(VertxTestContext context) throws IOException {
    // given
    Record record = recordWithParsedContentFromFile(Record.RecordType.MARC_HOLDING, PARSED_RECORD_PATH);

    // when
    Future<DataImportEventPayload> future = buildEventPayload(record);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext()).containsKey(DataImportContextKeys.ERROR);
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should build error payload without parsed record when title is absent in parsed record")
  void shouldBuildPayloadWithoutParsedRecord_whenTitleIsAbsent(VertxTestContext context) {
    // given
    Record record = new Record().withRecordType(Record.RecordType.MARC_HOLDING).withParsedRecord(
      new ParsedRecord().withId(UUID.randomUUID().toString())
        .withContent("{\"leader\":\"01240cas a2200397   4500\",\"fields\":[]}"));

    // when
    Future<DataImportEventPayload> future = buildEventPayload(record);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext()).containsKey(DataImportContextKeys.ERROR);
      assertThat(recordFromContext(result, EntityType.MARC_HOLDINGS).getParsedRecord()).isNull();
      context.completeNow();
    })));
  }

  private Future<DataImportEventPayload> buildEventPayload(Record record) {
    return payloadBuilder.buildEventPayload(new RecordTooLargeException(LARGE_PAYLOAD_ERROR_MESSAGE),
      okapiParams(TENANT_ID, TOKEN), JOB_EXECUTION_ID, record);
  }
}
