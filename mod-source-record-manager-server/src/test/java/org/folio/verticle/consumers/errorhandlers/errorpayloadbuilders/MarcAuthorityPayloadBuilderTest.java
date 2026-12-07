package org.folio.verticle.consumers.errorhandlers.errorpayloadbuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.verticle.VerticleTestSupport.okapiParams;
import static org.folio.verticle.VerticleTestSupport.recordFromContext;
import static org.folio.verticle.VerticleTestSupport.recordWithParsedContentFromFile;
import static org.junit.jupiter.api.Named.named;

import io.vertx.core.Future;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.io.IOException;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.verticle.consumers.errorhandlers.payloadbuilders.MarcAuthorityDiErrorPayloadBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

@ExtendWith(VertxExtension.class)
class MarcAuthorityPayloadBuilderTest {

  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";
  private static final String JOB_EXECUTION_ID = UUID.randomUUID().toString();
  private static final String PARSED_RECORD_PATH =
    "src/test/resources/org/folio/services/afterprocessing/parsedRecord.json";
  private static final String LARGE_PAYLOAD_ERROR_MESSAGE = "Record size is greater that MAX_REQUEST_SIZE";

  private final MarcAuthorityDiErrorPayloadBuilder payloadBuilder = new MarcAuthorityDiErrorPayloadBuilder();

  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({"MARC_AUTHORITY, true", "EDIFACT, false"})
  @DisplayName("should be eligible only for MARC authority records")
  void shouldCheckEligibility_whenRecordTypeIsGiven(Record.RecordType recordType, boolean expected) {
    // when
    boolean eligible = payloadBuilder.isEligible(recordType);

    // then
    assertThat(eligible).isEqualTo(expected);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("records")
  @DisplayName("should build error payload without parsed record")
  void shouldBuildPayloadWithoutParsedRecord_whenRecordIsTooLarge(Record record, VertxTestContext context) {
    // when
    Future<DataImportEventPayload> future =
      payloadBuilder.buildEventPayload(new RecordTooLargeException(LARGE_PAYLOAD_ERROR_MESSAGE),
        okapiParams(TENANT_ID, TOKEN), JOB_EXECUTION_ID, record);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext()).containsKey(DataImportContextKeys.ERROR);
      assertThat(recordFromContext(result, EntityType.MARC_AUTHORITY).getParsedRecord()).isNull();
      context.completeNow();
    })));
  }

  private static Stream<Named<Record>> records() throws IOException {
    return Stream.of(
      named("parsed record from file",
        recordWithParsedContentFromFile(Record.RecordType.MARC_AUTHORITY, PARSED_RECORD_PATH)),
      named("parsed record without title", new Record()
        .withRecordType(Record.RecordType.MARC_AUTHORITY)
        .withParsedRecord(new ParsedRecord().withId(UUID.randomUUID().toString())
          .withContent("{\"leader\":\"01240cas a2200397   4500\",\"fields\":[]}"))));
  }
}
