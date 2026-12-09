package org.folio.services;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.Date;
import java.util.UUID;
import org.folio.dao.JournalRecordDao;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.JournalServiceImpl;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class JournalServiceImplTest {

  private static final String TENANT_ID = "diku";

  @Mock
  private JournalRecordDao journalRecordDao;

  @InjectMocks
  private JournalServiceImpl journalService;

  @DisplayName("should call DAO save once when journal record is saved")
  @Test
  void shouldCallSaveOnce_whenRecordIsSaved() {
    // given
    JsonObject jsonJournalRecord = jsonJournalRecord();
    when(journalRecordDao.save(any(JournalRecord.class), eq(TENANT_ID))).thenReturn(Future.succeededFuture());

    // when
    journalService.save(jsonJournalRecord, TENANT_ID);

    // then
    verify(journalRecordDao).save(any(JournalRecord.class), eq(TENANT_ID));
  }

  @DisplayName("should call DAO batch save once when journal records are saved as batch")
  @Test
  void shouldCallSaveBatchOnce_whenBatchIsSaved() {
    // given
    JsonObject jsonJournalRecord = jsonJournalRecord();
    JsonArray jsonArray = new JsonArray()
      .add(jsonJournalRecord)
      .add(jsonJournalRecord)
      .add(jsonJournalRecord);
    when(journalRecordDao.saveBatch(any(), eq(TENANT_ID))).thenReturn(Future.succeededFuture());

    // when
    journalService.saveBatch(jsonArray, TENANT_ID);

    // then
    verify(journalRecordDao, never()).save(any(JournalRecord.class), eq(TENANT_ID));
    verify(journalRecordDao).saveBatch(any(), eq(TENANT_ID));
  }

  private static JsonObject jsonJournalRecord() {
    return JsonObject.mapFrom(new JournalRecord()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withSourceId(UUID.randomUUID().toString())
      .withSourceRecordOrder(1)
      .withEntityType(JournalRecord.EntityType.INSTANCE)
      .withEntityId(UUID.randomUUID().toString())
      .withEntityHrId(UUID.randomUUID().toString())
      .withActionType(JournalRecord.ActionType.CREATE)
      .withActionDate(new Date())
      .withActionStatus(JournalRecord.ActionStatus.COMPLETED));
  }
}
