package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.Record.RecordType.MARC_AUTHORITY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.vertx.core.json.JsonObject;
import java.io.IOException;
import org.folio.dataimport.testsupport.io.TestResources;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class AuthorityMappingNameSubjectMetadataCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String RULES_PATH = "src/test/resources/org/folio/mapping/";
  private static final String OLD_RULES = RULES_PATH + "rulesAuthoritySubjectMetadataOld.json";
  private static final String NEW_RULES = RULES_PATH + "rulesAuthoritySubjectMetadataNew.json";

  @InjectMocks
  private AuthorityMappingNameSubjectMetadataCustomMigration migration;

  @DisplayName("should update name subject metadata but not name-title rules when authority rules exist")
  @Test
  void shouldUpdateSubjectMetadataButNotNameTitleRules_whenRulesExist() throws IOException {
    // given
    givenExistingRules(MARC_AUTHORITY, new JsonObject(TestResources.readString(OLD_RULES)));
    givenInternalUpdateSucceeds(MARC_AUTHORITY);
    var expectedRules = readEncodedRules(NEW_RULES);

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertRulesUpdated(result, MARC_AUTHORITY, expectedRules);
  }

  @DisplayName("should not update rules when no mapping rules exist")
  @Test
  void shouldNotUpdateRules_whenNoRulesExist() {
    // given
    givenNoRules(MARC_AUTHORITY);

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(mappingRuleService, never()).update(any(), any(), any());
    verify(mappingRuleService, never()).internalUpdate(any(), any(), any());
    verify(mappingRuleService, never()).internalUpdate(any(), any(), any());
  }
}
