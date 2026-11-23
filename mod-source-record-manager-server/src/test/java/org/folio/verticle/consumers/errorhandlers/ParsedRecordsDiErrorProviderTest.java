package org.folio.verticle.consumers.errorhandlers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.verticle.VerticleTestSupport.okapiParams;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import io.vertx.core.Future;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.services.ChangeEngineService;
import org.folio.services.JobExecutionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@ExtendWith(VertxExtension.class)
class ParsedRecordsDiErrorProviderTest {
  private static final String JOB_EXECUTION_ID = UUID.randomUUID().toString();
  private static final String CHUNK_ID = "c1c1c1c1-0000-4000-8000-000000000001";
  private static final String TENANT_ID = "diku";
  private static final String TOKEN = "token";

  @Mock
  private JobExecutionService jobExecutionService;
  @Mock
  private ChangeEngineService changeEngineService;

  @InjectMocks
  private ParsedRecordsDiErrorProvider diErrorProvider;

  @BeforeEach
  void setUp() {
    MockitoAnnotations.openMocks(this);
  }

  @Test
  @DisplayName("should parse initial records when job execution exists")
  void shouldParseInitialRecords_whenJobExecutionExists(VertxTestContext context) {
    // given
    JobExecution jobExecution = new JobExecution().withId(JOB_EXECUTION_ID);
    when(jobExecutionService.getJobExecutionById(JOB_EXECUTION_ID, TENANT_ID))
      .thenReturn(Future.succeededFuture(Optional.of(jobExecution)));
    RawRecordsDto rawRecordsDto = new RawRecordsDto()
      .withInitialRecords(Lists.newArrayList(new InitialRecord()))
      .withRecordsMetadata(new RecordsMetadata().withContentType(RecordsMetadata.ContentType.MARC_JSON));
    when(changeEngineService.getParsedRecordsFromInitialRecords(eq(rawRecordsDto.getInitialRecords()),
      eq(rawRecordsDto.getRecordsMetadata().getContentType()), eq(jobExecution), eq(false), eq(CHUNK_ID)))
      .thenReturn(Lists.newArrayList(new Record().withParsedRecord(new ParsedRecord())));

    // when
    Future<List<Record>> future = diErrorProvider.getParsedRecordsFromInitialRecords(
      okapiParams(TENANT_ID, TOKEN), JOB_EXECUTION_ID, CHUNK_ID, rawRecordsDto);

    // then
    future.onComplete(context.succeeding(parsedRecords -> context.verify(() -> {
      assertThat(parsedRecords).hasSize(1);
      context.completeNow();
    })));
  }

  @Test
  @DisplayName("should return empty list when job execution is not found")
  void shouldReturnEmptyList_whenJobExecutionIsNotFound(VertxTestContext context) {
    // given
    when(jobExecutionService.getJobExecutionById(JOB_EXECUTION_ID, TENANT_ID))
      .thenReturn(Future.succeededFuture(Optional.empty()));

    // when
    Future<List<Record>> future = diErrorProvider.getParsedRecordsFromInitialRecords(
      okapiParams(TENANT_ID, TOKEN), JOB_EXECUTION_ID, CHUNK_ID, new RawRecordsDto());

    // then
    future.onComplete(context.succeeding(parsedRecords -> context.verify(() -> {
      assertThat(parsedRecords).isEmpty();
      context.completeNow();
    })));
  }
}
