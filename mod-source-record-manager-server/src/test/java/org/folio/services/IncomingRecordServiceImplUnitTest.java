package org.folio.services;

import static org.mockito.Mockito.verify;

import java.util.List;
import org.folio.dao.IncomingRecordDao;
import org.folio.rest.jaxrs.model.IncomingRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class IncomingRecordServiceImplUnitTest {

  private static final String TENANT_ID = "diku";

  @Mock
  private IncomingRecordDao incomingRecordDao;

  @InjectMocks
  private IncomingRecordServiceImpl incomingRecordService;

  @DisplayName("should delegate to DAO when record is requested by id")
  @Test
  void shouldDelegateToDao_whenGetById() {
    // given
    var id = "record-id";

    // when
    incomingRecordService.getById(id, TENANT_ID);

    // then
    verify(incomingRecordDao).getById(id, TENANT_ID);
  }

  @DisplayName("should delegate to DAO when batch of records is saved")
  @Test
  void shouldDelegateToDao_whenSaveBatch() {
    // given
    var incomingRecords = List.of(new IncomingRecord());

    // when
    incomingRecordService.saveBatch(incomingRecords, TENANT_ID);

    // then
    verify(incomingRecordDao).saveBatch(incomingRecords, TENANT_ID);
  }
}
