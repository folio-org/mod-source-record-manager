package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.DELETE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MODIFY;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.folio.support.JournalRecordBuilder.saveInOrder;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.junit5.VertxTestContext;
import io.vertx.pgclient.PgException;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.rest.jaxrs.model.InitJobExecutionsRsDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.persist.PostgresClient;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class JournalRecordDaoIT extends AbstractIntegrationTest {

  private JournalRecordDao journalRecordDao;

  @BeforeEach
  void setUpDao() {
    journalRecordDao = new JournalRecordDaoImpl(new PostgresClientFactory(vertx));
  }

  @DisplayName("should return sorted instance list by action type")
  @Test
  void shouldReturnSortedInstanceListByActionType(VertxTestContext testContext) {
    assertSortedByActionType(testContext, JournalRecord.EntityType.INSTANCE);
  }

  @DisplayName("should return sorted authority list by action type")
  @Test
  void shouldReturnSortedAuthorityListByActionType(VertxTestContext testContext) {
    assertSortedByActionType(testContext, JournalRecord.EntityType.MARC_AUTHORITY);
  }

  @DisplayName("should return sorted order list by action type")
  @Test
  void shouldReturnSortedOrderListByActionType(VertxTestContext testContext) {
    assertSortedByActionType(testContext, JournalRecord.EntityType.ORDER);
  }

  @DisplayName("should retry on deadlock and succeed")
  @Test
  void shouldRetryOnDeadlockAndSucceed(VertxTestContext context) {
    // given
    var factory = mock(PostgresClientFactory.class);
    var client = mock(PostgresClient.class);
    when(factory.createInstance(anyString())).thenReturn(client);
    when(factory.getVertx()).thenReturn(vertx);
    PgException deadlockException = new PgException("Deadlock", "ERROR", "40P01", "Deadlock detected");
    when(client.execute(anyString(), anyList()))
      .thenReturn(Future.failedFuture(deadlockException)) // First attempt fails
      .thenReturn(Future.succeededFuture());             // Second attempt succeeds

    // when & then
    new JournalRecordDaoImpl(factory).saveBatch(journalRecords(), TENANT_ID)
      .onComplete(context.succeeding(v -> context.verify(() -> {
        verify(client, times(2)).execute(anyString(), anyList());
        context.completeNow();
      })));
  }

  @DisplayName("should not retry on other errors")
  @Test
  void shouldNotRetryOnOtherErrors(VertxTestContext context) {
    // given
    var factory = mock(PostgresClientFactory.class);
    var client = mock(PostgresClient.class);
    when(factory.createInstance(anyString())).thenReturn(client);
    PgException otherError = new PgException("Constraint violation", "ERROR", "23505", "Unique violation");
    when(client.execute(anyString(), anyList()))
      .thenReturn(Future.failedFuture(otherError));

    // when & then
    new JournalRecordDaoImpl(factory).saveBatch(journalRecords(), TENANT_ID)
      .onComplete(context.failing(throwable -> context.verify(() -> {
        verify(client, times(1)).execute(anyString(), anyList());
        context.completeNow();
      })));
  }

  @DisplayName("should return sorted journal record list by error message")
  @Test
  void shouldReturnSortedJournalRecordListByErrorMessage(VertxTestContext testContext) {
    // given
    JobExecution jobExec = createJobExecution();
    JournalRecord journalRecord1 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .created(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC)
      .entity(UUID.randomUUID().toString(), null)
      .failed("Record creation error")
      .build();

    JournalRecord journalRecord2 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .action(MODIFY, JournalRecord.EntityType.INSTANCE)
      .entity(UUID.randomUUID().toString(), null)
      .failed("Instance was not updated")
      .build();

    JournalRecord journalRecord3 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .action(DELETE, JournalRecord.EntityType.INSTANCE)
      .entity(UUID.randomUUID().toString(), null)
      .failed("No action taken")
      .build();

    // when
    var getFuture = saveInOrder(journalRecordDao, TENANT_ID, journalRecord1, journalRecord2, journalRecord3)
      .compose(ar -> journalRecordDao.getByJobExecutionId(jobExec.getId(), "error", "desc", TENANT_ID));

    // then
    getFuture.onComplete(testContext.succeeding(journalRecords -> testContext.verify(() -> {
      assertThat(journalRecords).hasSize(3).extracting(JournalRecord::getError)
        .isSortedAccordingTo(Comparator.reverseOrder()).doesNotHaveDuplicates();
      testContext.completeNow();
    })));
  }

  @DisplayName("should update only 2 journal records by order id and job execution id")
  @Test
  void shouldUpdateOnly2JournalRecordsByOrderIdAndJobExecutionId(VertxTestContext testContext) {
    // given
    JobExecution jobExec = createJobExecution();
    String orderId = UUID.randomUUID().toString();

    JournalRecord journalRecord1 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .created(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC)
      .entity(UUID.randomUUID().toString(), null)
      .orderId(orderId)
      .build();

    JournalRecord journalRecord2 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .action(MODIFY, JournalRecord.EntityType.INSTANCE)
      .entity(UUID.randomUUID().toString(), null)
      .orderId(orderId)
      .build();

    JournalRecord journalRecord3 = failedRecordOfAnotherOrder(jobExec.getId());

    // when
    Future<Integer> updatedFuture =
      saveInOrder(journalRecordDao, TENANT_ID, journalRecord1, journalRecord2, journalRecord3)
        .compose(ar -> journalRecordDao.updateErrorJournalRecordsByOrderIdAndJobExecution(jobExec.getId(), orderId,
          "Testing Error", TENANT_ID));

    // then
    updatedFuture.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      int updatedCount = result;
      assertThat(updatedCount).isEqualTo(2);
      testContext.completeNow();
    })));
  }

  private void assertSortedByActionType(VertxTestContext testContext, JournalRecord.EntityType entityType) {
    // given
    JobExecution jobExec = createJobExecution();

    JournalRecord journalRecord1 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .created(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC)
      .entity(UUID.randomUUID().toString(), null)
      .failed("Record creation error")
      .build();

    JournalRecord journalRecord2 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .action(MODIFY, entityType)
      .entity(UUID.randomUUID().toString(), null)
      .failed(entityType.value() + " was not updated")
      .build();

    JournalRecord journalRecord3 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .action(DELETE, entityType)
      .entity(UUID.randomUUID().toString(), null)
      .failed("No action taken")
      .build();

    // when
    var getFuture = saveInOrder(journalRecordDao, TENANT_ID, journalRecord1, journalRecord2, journalRecord3)
      .compose(ar -> journalRecordDao.getByJobExecutionId(jobExec.getId(), "action_type", "asc", TENANT_ID));

    // then
    getFuture.onComplete(testContext.succeeding(journalRecords -> testContext.verify(() -> {
      assertThat(journalRecords).hasSize(3);
      assertThat(journalRecords).extracting(JournalRecord::getActionType).isSorted().doesNotHaveDuplicates();
      testContext.completeNow();
    })));
  }

  private List<JournalRecord> journalRecords() {
    InitJobExecutionsRsDto response = constructAndPostInitJobExecutionRqDto(1);
    List<JobExecution> createdJobExecutions = response.getJobExecutions();
    assertThat(createdJobExecutions).hasSize(1);
    JobExecution jobExec = createdJobExecutions.getFirst();

    JournalRecord journalRecord = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .created(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC)
      .entity(UUID.randomUUID().toString(), null)
      .build()
      .withId(UUID.randomUUID().toString());

    JournalRecord journalRecord2 = journalRecord(jobExec.getId(), UUID.randomUUID().toString())
      .created(JournalRecord.EntityType.MARC_BIBLIOGRAPHIC)
      .entity(UUID.randomUUID().toString(), null)
      .build()
      .withId(UUID.randomUUID().toString());

    return List.of(journalRecord, journalRecord2);
  }

  private JobExecution createJobExecution() {
    List<JobExecution> createdJobExecutions = constructAndPostInitJobExecutionRqDto(1).getJobExecutions();
    assertThat(createdJobExecutions).hasSize(1);
    return createdJobExecutions.getFirst();
  }

  private static JournalRecord failedRecordOfAnotherOrder(String jobExecutionId) {
    return journalRecord(jobExecutionId, UUID.randomUUID().toString())
      .action(DELETE, JournalRecord.EntityType.INSTANCE)
      .entity(UUID.randomUUID().toString(), null)
      .orderId(UUID.randomUUID().toString())
      .error("Testing Error")
      .build();
  }
}
