package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.junit5.VertxTestContext;
import java.util.List;
import java.util.UUID;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.IncomingRecord;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class IncomingRecordDaoImplIT extends AbstractIntegrationTest {

  private IncomingRecordDao incomingRecordDao;
  private String jobExecutionId;

  @BeforeEach
  void setUp() {
    incomingRecordDao = new IncomingRecordDaoImpl(new PostgresClientFactory(vertx));
    jobExecutionId = constructAndPostInitJobExecutionRqDto(1).getJobExecutions().getFirst().getId();
  }

  @DisplayName("should get saved record by id")
  @Test
  void shouldGetById(VertxTestContext context) {
    // given
    String id = UUID.randomUUID().toString();

    // when & then
    incomingRecordDao.saveBatch(List.of(buildIncomingRecord(id)), TENANT_ID)
      .compose(saved -> incomingRecordDao.getById(id, TENANT_ID))
      .onComplete(context.succeeding(found -> context.verify(() -> {
        assertThat(found).hasValueSatisfying(incomingRecord -> {
          assertThat(incomingRecord.getId()).isEqualTo(id);
          assertThat(incomingRecord.getJobExecutionId()).isEqualTo(jobExecutionId);
          assertThat(incomingRecord.getRawRecordContent()).isEqualTo("rawRecord");
          assertThat(incomingRecord.getParsedRecordContent()).isEqualTo("parsedRecord");
        });
        context.completeNow();
      })));
  }

  @DisplayName("should save a batch of records")
  @Test
  void shouldSaveBatch(VertxTestContext context) {
    // given
    var records = List.of(buildIncomingRecord(UUID.randomUUID().toString()),
      buildIncomingRecord(UUID.randomUUID().toString()));

    // when & then
    incomingRecordDao.saveBatch(records, TENANT_ID)
      .onComplete(context.succeeding(saved -> context.verify(() -> {
        assertThat(saved).hasSize(2);
        context.completeNow();
      })));
  }

  private IncomingRecord buildIncomingRecord(String id) {
    return new IncomingRecord()
      .withId(id).withJobExecutionId(jobExecutionId).withRecordType(IncomingRecord.RecordType.MARC_BIB).withOrder(0)
      .withRawRecordContent("rawRecord").withParsedRecordContent("parsedRecord");
  }
}
