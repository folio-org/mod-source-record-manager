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

class BibliographicCumulativeIndexFindingAidsCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String RULES_TEMPLATE = """
    {
      "555": [
          {
            "entity": [
              {
                "target": "notes.instanceNoteTypeId",
                "description": "Instance note type id",
                "subfield": [
                  "a",
                  "b",
                  "c",
                  "d",
                  "u",
                  "3"
                ],
                "applyRulesOnConcatenatedData": true,
                "rules": [
                  {
                    "conditions": [
                      {
                        "type": "set_note_type_id",
                        "parameter": {
                          "name": "%s"
                        }
                      }
                    ]
                  }
                ]
              }
            ]
          }
      ]
    }
    """;

  @InjectMocks
  private BibliographicCumulativeIndexFindingAidsCustomMigration migration;

  @DisplayName("should fix the 'Finding Aids' note type name when rules exist")
  @Test
  void shouldFixFindingAidsNoteTypeName_whenRulesExist() {
    // given
    givenExistingRules(MARC_BIB, new JsonObject(RULES_TEMPLATE.formatted("Cumulative Index / Finding Aides notes")));
    givenInternalUpdateSucceeds(MARC_BIB);
    var expectedRules = new JsonObject(RULES_TEMPLATE.formatted("Cumulative Index / Finding Aids notes"));

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    assertThat(new JsonObject(captureInternallyUpdatedRules(MARC_BIB))).isEqualTo(expectedRules);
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
