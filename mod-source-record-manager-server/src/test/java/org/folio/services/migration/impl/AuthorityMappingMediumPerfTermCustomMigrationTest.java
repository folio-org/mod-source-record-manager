package org.folio.services.migration.impl;

import static org.folio.Record.RecordType.MARC_AUTHORITY;

import io.vertx.core.json.JsonObject;
import java.io.IOException;
import org.folio.dataimport.testsupport.io.TestResources;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class AuthorityMappingMediumPerfTermCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String PATH = "src/test/resources/org/folio/mapping/mediumPerfTerm/";

  @InjectMocks
  private AuthorityMappingMediumPerfTermCustomMigration migration;

  @DisplayName("should add medium of performance term fields to existing MARC authority rules")
  @Test
  void shouldAddMediumPerfTermFields_whenAuthorityRulesExist() throws IOException {
    // given
    var existingRules = TestResources.readString(PATH + "rulesAuthorityMediumPerfTermExisted.json");
    givenExistingRules(MARC_AUTHORITY, new JsonObject(existingRules));
    givenInternalUpdateSucceeds(MARC_AUTHORITY);
    var expectedRules = readEncodedRules(PATH + "rulesAuthorityMediumPerfTermExpected.json");

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertRulesUpdated(result, MARC_AUTHORITY, expectedRules);
  }
}
