package org.folio.services.migration.impl;

import static org.folio.Record.RecordType.MARC_AUTHORITY;

import io.vertx.core.json.JsonObject;
import java.io.IOException;
import org.folio.dataimport.testsupport.io.TestResources;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class AuthorityMappingGeneralSubdivisionCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String PATH = "src/test/resources/org/folio/mapping/generalSubdivision/";

  @InjectMocks
  private AuthorityMappingGeneralSubdivisionCustomMigration migration;

  @DisplayName("should add general subdivision fields to existing MARC authority rules")
  @Test
  void shouldAddGeneralSubdivisionFields_whenAuthorityRulesExist() throws IOException {
    // given
    var existingRules = TestResources.readString(PATH + "rulesAuthorityGeneralSubdivisionExisted.json");
    givenExistingRules(MARC_AUTHORITY, new JsonObject(existingRules));
    givenInternalUpdateSucceeds(MARC_AUTHORITY);
    var expectedRules = readEncodedRules(PATH + "rulesAuthorityGeneralSubdivisionExpected.json");

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertRulesUpdated(result, MARC_AUTHORITY, expectedRules);
  }
}
