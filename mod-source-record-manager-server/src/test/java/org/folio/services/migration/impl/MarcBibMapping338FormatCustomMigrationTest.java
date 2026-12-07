package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.Record.RecordType.MARC_BIB;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.vertx.core.json.JsonObject;
import java.io.IOException;
import org.folio.dataimport.testsupport.io.TestResources;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class MarcBibMapping338FormatCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String EXISTING_RULE = "src/test/resources/org/folio/mapping/format/unmodified.json";
  private static final String EXPECTED_RULE = "src/test/resources/org/folio/mapping/format/updated.json";

  @InjectMocks
  private MarcBibMapping338FormatCustomMigration migration;

  @DisplayName("should update format rule of field 338 when rule is unmodified")
  @Test
  void shouldUpdateFormatRule_whenRuleIsUnmodified() throws IOException {
    // given
    givenExistingRules(MARC_BIB, new JsonObject(TestResources.readString(EXISTING_RULE)));
    givenInternalUpdateSucceeds(MARC_BIB);
    var expectedRules = readEncodedRules(EXPECTED_RULE);

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertRulesUpdated(result, MARC_BIB, expectedRules);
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
