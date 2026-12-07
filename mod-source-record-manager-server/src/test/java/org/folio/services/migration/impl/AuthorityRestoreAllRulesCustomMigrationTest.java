package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.Record.RecordType.MARC_AUTHORITY;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import org.folio.services.MappingRuleService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class AuthorityRestoreAllRulesCustomMigrationTest {

  private static final String TENANT_ID = "test";

  @Mock
  private MappingRuleService mappingRuleService;
  @InjectMocks
  private AuthorityRestoreAllRulesCustomMigration migration;

  @DisplayName("should succeed when all authority rules are restored")
  @Test
  void shouldSucceed_whenRestoringAllAuthorityRules() {
    // given
    when(mappingRuleService.restore(MARC_AUTHORITY, TENANT_ID)).thenReturn(Future.succeededFuture());

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(mappingRuleService).restore(MARC_AUTHORITY, TENANT_ID);
  }

  @DisplayName("should fail with the cause when restoring authority rules fails")
  @Test
  void shouldFail_whenRestoringAuthorityRulesFails() {
    // given
    when(mappingRuleService.restore(MARC_AUTHORITY, TENANT_ID)).thenReturn(Future.failedFuture("Error"));

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.failed()).isTrue();
    assertThat(result.cause()).hasMessage("Error");
  }
}
