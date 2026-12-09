package org.folio.services.migration.impl;

import static org.folio.Record.RecordType.MARC_AUTHORITY;

import io.vertx.core.json.JsonObject;
import java.io.IOException;
import org.folio.dataimport.testsupport.io.TestResources;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class AuthorityMappingGeographicSubdivisionCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String PATH = "src/test/resources/org/folio/mapping/geographicSubdivision/";

  @InjectMocks
  private AuthorityMappingGeographicSubdivisionCustomMigration migration;

  @DisplayName("should add geographic subdivision fields to existing MARC authority rules")
  @Test
  void shouldAddGeographicSubdivisionFields_whenAuthorityRulesExist() throws IOException {
    // given
    var existingRules = TestResources.readString(PATH + "rulesAuthorityGeographicSubdivisionExisted.json");
    givenExistingRules(MARC_AUTHORITY, new JsonObject(existingRules));
    givenInternalUpdateSucceeds(MARC_AUTHORITY);
    var expectedRules = readEncodedRules(PATH + "rulesAuthorityGeographicSubdivisionExpected.json");

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertRulesUpdated(result, MARC_AUTHORITY, expectedRules);
  }
}
