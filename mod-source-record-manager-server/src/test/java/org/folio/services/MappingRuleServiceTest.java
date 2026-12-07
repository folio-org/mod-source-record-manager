package org.folio.services;

import static io.vertx.core.Future.succeededFuture;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.util.Optional;
import org.folio.Record;
import org.folio.dao.MappingRuleDao;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@ExtendWith(VertxExtension.class)
class MappingRuleServiceTest {

  private static final String TEST_TENANT = "tenant";
  @Mock
  private MappingRuleDao mappingRuleDao;
  @Mock
  private MappingRuleCache mappingRuleCache;

  private MappingRuleServiceImpl ruleService;

  private AutoCloseable mocks;

  @BeforeEach
  void setUp() {
    mocks = MockitoAnnotations.openMocks(this);
    ruleService = new MappingRuleServiceImpl(mappingRuleDao, mappingRuleCache);
  }

  @AfterEach
  void tearDown() throws Exception {
    mocks.close();
  }

  @DisplayName("should save default rules when there are none")
  @Test
  void shouldSaveDefaultRules_whenNoRulesExist(VertxTestContext context) {
    // given
    when(mappingRuleDao.get(eq(Record.RecordType.MARC_BIB), any())).thenReturn(succeededFuture(Optional.empty()));
    when(mappingRuleDao.save(any(), eq(Record.RecordType.MARC_BIB), any())).thenReturn(succeededFuture("random-id"));

    // when
    var future = ruleService.saveDefaultRules(Record.RecordType.MARC_BIB, TEST_TENANT);

    // then
    verify(mappingRuleDao, times(1)).save(any(), eq(Record.RecordType.MARC_BIB), any());
    future.onComplete(context.succeedingThenComplete());
  }

  @DisplayName("should not save default rules when rules already exist")
  @Test
  void shouldNotSaveDefaultRules_whenRulesAlreadyExist(VertxTestContext context) {
    // given
    when(mappingRuleDao.get(eq(Record.RecordType.MARC_BIB), any()))
      .thenReturn(succeededFuture(Optional.of(new JsonObject())));

    // when
    var future = ruleService.saveDefaultRules(Record.RecordType.MARC_BIB, TEST_TENANT);

    // then
    verify(mappingRuleDao, never()).save(any(), eq(Record.RecordType.MARC_BIB), any());
    future.onComplete(context.succeedingThenComplete());
  }

  @DisplayName("should restore default authority rules when rules exist")
  @Test
  void shouldRestoreDefaultRules_whenRecordTypeIsAuthority(VertxTestContext context) {
    // given
    givenExistingAuthorityRules();

    // when
    var future = ruleService.restore(Record.RecordType.MARC_AUTHORITY, TEST_TENANT);

    // then
    future.onComplete(context.succeedingThenComplete());
  }

  @DisplayName("should reject update of authority rules")
  @Test
  void shouldRejectUpdate_whenRecordTypeIsAuthority(VertxTestContext context) {
    // given
    givenExistingAuthorityRules();

    // when
    var future = ruleService.update(new JsonObject().encode(), Record.RecordType.MARC_AUTHORITY, TEST_TENANT);

    // then
    verify(mappingRuleDao, never()).update(any(), eq(Record.RecordType.MARC_AUTHORITY), any());
    future.onComplete(context.failingThenComplete());
  }

  @DisplayName("should update authority rules when updated internally")
  @Test
  void shouldUpdateAuthorityRules_whenUpdatedInternally(VertxTestContext context) {
    // given
    givenExistingAuthorityRules();

    // when
    var future = ruleService.internalUpdate(new JsonObject().encode(), Record.RecordType.MARC_AUTHORITY, TEST_TENANT);

    // then
    verify(mappingRuleDao, times(1)).update(any(), eq(Record.RecordType.MARC_AUTHORITY), any());
    future.onComplete(context.succeedingThenComplete());
  }

  private void givenExistingAuthorityRules() {
    when(mappingRuleDao.get(eq(Record.RecordType.MARC_AUTHORITY), any()))
      .thenReturn(succeededFuture(Optional.of(new JsonObject())));
    when(mappingRuleDao.update(any(), eq(Record.RecordType.MARC_AUTHORITY), any()))
      .thenReturn(succeededFuture(new JsonObject()));
  }
}
