package org.folio.services.migration.impl;

import static org.folio.Record.RecordType.MARC_AUTHORITY;

import io.vertx.core.json.JsonObject;
import java.io.IOException;
import org.folio.dataimport.testsupport.io.TestResources;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class AuthorityMappingIdentifierTypeCodeCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String PATH = "src/test/resources/org/folio/mapping/identifierTypeCode/";

  @InjectMocks
  private AuthorityMappingIdentifierTypeCodeCustomMigration migration;

  @DisplayName("should update identifier type conditions to code based ones in existing rules")
  @Test
  void shouldUseCodeBasedIdentifierTypeConditions_whenAuthorityRulesExist() throws IOException {
    // given
    var existingRules = TestResources.readString(PATH + "rulesAuthorityIdentifierTypeCodeExisted.json");
    givenExistingRules(MARC_AUTHORITY, new JsonObject(existingRules));
    givenInternalUpdateSucceeds(MARC_AUTHORITY);
    var expectedRules = readEncodedRules(PATH + "rulesAuthorityIdentifierTypeCodeExpected.json");

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertRulesUpdated(result, MARC_AUTHORITY, expectedRules);
  }
}
