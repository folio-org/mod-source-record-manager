package org.folio.verticle.consumers.errorhandlers.errorpayloadbuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.ActionProfile.FolioRecord.INVOICE;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MAPPING_PROFILE;
import static org.folio.verticle.VerticleTestSupport.okapiParams;
import static org.folio.verticle.VerticleTestSupport.recordFromContext;
import static org.folio.verticle.consumers.errorhandlers.payloadbuilders.EdifactDiErrorPayloadBuilder.INVOICE_LINES_FIELD;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.processing.mapping.MappingManager;
import org.folio.processing.mapping.mapper.MappingContext;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.RawRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.JobExecutionService;
import org.folio.verticle.consumers.errorhandlers.payloadbuilders.EdifactDiErrorPayloadBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

@ExtendWith(VertxExtension.class)
class EdifactErrorPayloadBuilderTest {
  private static final String LARGE_PAYLOAD_ERROR_MESSAGE = "Large payload!";
  private static final String INVOICE_KEY = "INVOICE";
  private static final String INVOICE_LINES_KEY = "INVOICE_LINES";
  private static final String EDIFACT_INVOICE_KEY = "EDIFACT_INVOICE";
  private static final String JOB_EXECUTION_ID = UUID.randomUUID().toString();
  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";

  @Mock
  private JobExecutionService jobExecutionService;

  @InjectMocks
  private EdifactDiErrorPayloadBuilder payloadBuilder;

  @BeforeEach
  void setUp() {
    MockitoAnnotations.openMocks(this);
  }

  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({"EDIFACT, true", "MARC_AUTHORITY, false"})
  @DisplayName("should be eligible only for EDIFACT records")
  void shouldCheckEligibility_whenRecordTypeIsGiven(Record.RecordType recordType, boolean expected) {
    // when
    boolean eligible = payloadBuilder.isEligible(recordType);

    // then
    assertThat(eligible).isEqualTo(expected);
  }

  @Test
  @DisplayName("should build error payload with invoice data when job execution has mapping profile")
  void shouldBuildEventPayload_whenJobExecutionHasMappingProfile(VertxTestContext context) {
    // given
    stubJobExecution(Optional.of(jobExecutionWithActionProfile()));
    Record record = edifactRecord().withParsedRecord(new ParsedRecord().withId(UUID.randomUUID().toString()));

    // when
    Future<DataImportEventPayload> future = buildEventPayload(record);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext()).containsKeys(INVOICE_KEY, INVOICE_LINES_KEY, EDIFACT_INVOICE_KEY);

      Record contextRecord = recordFromContext(result, EntityType.EDIFACT_INVOICE);
      assertThat(contextRecord.getParsedRecord()).isNull();
      assertThat(contextRecord.getRawRecord()).isNull();
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should build error payload without invoice data when job execution is not found")
  void shouldBuildEventPayloadWithoutInvoice_whenJobExecutionIsNotFound(VertxTestContext context) {
    // given
    stubJobExecution(Optional.empty());

    // when
    Future<DataImportEventPayload> future = buildEventPayload(edifactRecord());

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext())
        .containsEntry(DataImportContextKeys.ERROR, LARGE_PAYLOAD_ERROR_MESSAGE)
        .containsKey(EDIFACT_INVOICE_KEY);

      Record contextRecord = recordFromContext(result, EntityType.EDIFACT_INVOICE);
      assertThat(contextRecord.getParsedRecord()).isNull();
      assertThat(contextRecord.getRawRecord()).isNull();

      assertThat(result.getContext()).doesNotContainKeys(INVOICE_KEY, INVOICE_LINES_KEY);
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should build error payload without invoice lines when record has no parsed content")
  void shouldBuildEventPayloadWithoutInvoiceLines_whenRecordHasNoParsedContent(VertxTestContext context) {
    // given
    stubJobExecution(Optional.of(new JobExecution().withId(JOB_EXECUTION_ID)
      .withJobProfileSnapshotWrapper(new ProfileSnapshotWrapper().withContentType(MAPPING_PROFILE))));

    // when
    Future<DataImportEventPayload> future = buildEventPayload(edifactRecord().withRawRecord(new RawRecord()));

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result.getEventType()).isEqualTo(DI_ERROR.value());
      assertThat(result.getContext())
        .containsEntry(DataImportContextKeys.ERROR, LARGE_PAYLOAD_ERROR_MESSAGE)
        .containsKey(EDIFACT_INVOICE_KEY);

      assertThat(recordFromContext(result, EntityType.EDIFACT_INVOICE).getParsedRecord()).isNull();

      assertThat(result.getContext())
        .containsKey(INVOICE_KEY)
        .doesNotContainKey(INVOICE_LINES_KEY);
      context.completeNow();
    })));
  }

  private void stubJobExecution(Optional<JobExecution> jobExecution) {
    when(jobExecutionService.getJobExecutionById(JOB_EXECUTION_ID, TENANT_ID))
      .thenReturn(Future.succeededFuture(jobExecution));
  }

  private Future<DataImportEventPayload> buildEventPayload(Record record) {
    try (var mockedStatic = Mockito.mockStatic(MappingManager.class)) {
      mockedStatic.when(() -> MappingManager.map(any(DataImportEventPayload.class), any(MappingContext.class)))
        .thenReturn(new DataImportEventPayload().withContext(payloadContext()));
      return payloadBuilder.buildEventPayload(new RecordTooLargeException(LARGE_PAYLOAD_ERROR_MESSAGE),
        okapiParams(TENANT_ID, TOKEN), JOB_EXECUTION_ID, record);
    }
  }

  private static Record edifactRecord() {
    return new Record().withRecordType(Record.RecordType.EDIFACT);
  }

  private static HashMap<String, String> payloadContext() {
    HashMap<String, String> payloadContext = Maps.newHashMap();
    payloadContext.put(INVOICE.value(), new JsonObject()
      .put(EdifactDiErrorPayloadBuilder.INVOICE_FIELD, new JsonObject()
        .put(INVOICE_LINES_FIELD, new JsonArray().add(new JsonObject()))).encode());
    payloadContext.put(DataImportContextKeys.ERROR, LARGE_PAYLOAD_ERROR_MESSAGE);
    return payloadContext;
  }

  private static JobExecution jobExecutionWithActionProfile() {
    ProfileSnapshotWrapper profileSnapshotWrapper = new ProfileSnapshotWrapper()
      .withContentType(ACTION_PROFILE)
      .withChildSnapshotWrappers(Lists.newArrayList(new ProfileSnapshotWrapper().withContentType(MAPPING_PROFILE)));

    return new JobExecution()
      .withId(JOB_EXECUTION_ID)
      .withJobProfileSnapshotWrapper(profileSnapshotWrapper);
  }
}
