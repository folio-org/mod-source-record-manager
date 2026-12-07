package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.Record.RecordType.MARC_BIB;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class BibliographicCancelledLccnMappingRenamingMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String EXISTING_RULES = """
    {"010":[{"entity":[{
    "target":"identifiers.identifierTypeId","description":"Identifier Type for LCCN",
    "subfield":["a"],"rules":[{"conditions":[{"type":"set_identifier_type_id_by_name",
    "parameter":{"name":"LCCN"}}]}]},{
    "target":"identifiers.value","description":"Library of Congress Control Number",
    "subfield":["a"],"rules":[{"conditions":[{"type":"trim"}]}]},{
    "target":"identifiers.identifierTypeId","description":"Identifier Type for Cancelled LCCN",
    "subfield":["z"],"rules":[{"conditions":[{"type":"set_identifier_type_id_by_name",
    "parameter":{"name":"Cancelled LCCN"}}]}]},{
    "target":"identifiers.value","description":"Cancelled Library of Congress Control Number",
    "subfield":["z"],"rules":[{"conditions":[{"type":"trim"}]}]}]}]}
    """;
  private static final String EXPECTED_RULES = """
    {"010":[{"entity":[{
    "target":"identifiers.identifierTypeId","description":"Identifier Type for LCCN",
    "subfield":["a"],"rules":[{"conditions":[{"type":"set_identifier_type_id_by_name",
    "parameter":{"name":"LCCN"}}]}]},{
    "target":"identifiers.value","description":"Library of Congress Control Number",
    "subfield":["a"],"rules":[{"conditions":[{"type":"trim"}]}]},{
    "target":"identifiers.identifierTypeId","description":"Identifier Type for Canceled LCCN",
    "subfield":["z"],"rules":[{"conditions":[{"type":"set_identifier_type_id_by_name",
    "parameter":{"name":"Canceled LCCN"}}]}]},{
    "target":"identifiers.value","description":"Cancelled Library of Congress Control Number",
    "subfield":["z"],"rules":[{"conditions":[{"type":"trim"}]}]}]}]}
    """;

  @InjectMocks
  private BibliographicCancelledLccnMappingRenamingMigration migration;

  @DisplayName("should rename Cancelled LCCN to Canceled LCCN when rules exist")
  @Test
  void shouldRenameCancelledLccn_whenRulesExist() {
    // given
    givenExistingRules(MARC_BIB, new JsonObject(EXISTING_RULES));
    givenInternalUpdateSucceeds(MARC_BIB);

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    assertThat(new JsonObject(captureInternallyUpdatedRules(MARC_BIB))).isEqualTo(new JsonObject(EXPECTED_RULES));
  }

  @DisplayName("should not update rules when no mapping rules exist")
  @Test
  void shouldNotUpdateRules_whenNoRulesExist() {
    // given
    givenNoRules(MARC_BIB);

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(mappingRuleService, never()).update(any(), any(), any());
    verify(mappingRuleService, never()).internalUpdate(any(), any(), any());
  }
}
