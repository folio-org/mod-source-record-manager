package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.Record.RecordType.MARC_BIB;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.io.IOException;
import org.folio.dataimport.testsupport.io.TestResources;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class MarcBibMapping653SubjectSourceCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String UNMODIFIED_RULES =
    "src/test/resources/org/folio/mapping/subject653source/unmodified.json";
  private static final String UPDATED_RULES =
    "src/test/resources/org/folio/mapping/subject653source/updated.json";

  @InjectMocks
  private MarcBibMapping653SubjectSourceCustomMigration migration;

  @DisplayName("should set all subject sources to 'Source not specified' when field 653 rules exist")
  @Test
  void shouldSetSourceNotSpecified_whenField653RulesExist() throws IOException {
    // given
    givenExistingRules(MARC_BIB, new JsonObject(TestResources.readString(UNMODIFIED_RULES)));
    givenInternalUpdateSucceeds(MARC_BIB);
    var expectedRules = readEncodedRules(UPDATED_RULES);

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertRulesUpdated(result, MARC_BIB, expectedRules);
  }

  @DisplayName("should save unchanged rules when there is no field 653")
  @Test
  void shouldKeepRulesUnchanged_whenNoField653() {
    // given
    var rulesWithout653 = new JsonObject().put("600", new JsonArray());
    var expectedRules = rulesWithout653.encode();
    givenExistingRules(MARC_BIB, rulesWithout653);
    givenInternalUpdateSucceeds(MARC_BIB);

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
    verify(mappingRuleService, never()).internalUpdate(anyString(), any(), anyString());
  }
}
