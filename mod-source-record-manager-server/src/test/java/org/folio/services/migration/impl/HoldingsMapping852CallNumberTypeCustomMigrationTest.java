package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.Record.RecordType.MARC_HOLDING;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;

class HoldingsMapping852CallNumberTypeCustomMigrationTest extends AbstractMappingRulesMigrationTest {

  private static final String EXISTING_RULES =
    "{\"852\":[{\"entity\":[{\"target\":\"callNumberTypeId\","
    + "\"description\":\"Call number type\",\"subfield\":[],"
    + "\"rules\":[{\"conditions\":[{\"type\":\"set_call_number_type_id\"}]}]},"
    + "{\"target\":\"permanentLocationId\",\"description\":"
    + "\"Shelving location\",\"subfield\":[\"b\"],\"rules\":"
    + "[{\"conditions\":[{\"type\":\"set_permanent_location_id\"}]}]}]}]}";
  private static final String EXPECTED_RULES =
    "{\"852\":[{\"entity\":[{\"target\":\"callNumberTypeId\","
    + "\"description\":\"Call number type\",\"subfield\":[\"b\"],"
    + "\"rules\":[{\"conditions\":[{\"type\":\"set_call_number_type_id\"}]}]},"
    + "{\"target\":\"permanentLocationId\",\"description\":"
    + "\"Shelving location\",\"subfield\":[\"b\"],\"rules\":"
    + "[{\"conditions\":[{\"type\":\"set_permanent_location_id\"}]}]}]}]}";

  @InjectMocks
  private HoldingsMapping852CallNumberTypeCustomMigration migration;

  @DisplayName("should add subfield b to call number type rule when rules exist")
  @Test
  void shouldAddSubfieldToCallNumberTypeRule_whenRulesExist() {
    // given
    givenExistingRules(MARC_HOLDING, new JsonObject(EXISTING_RULES));
    when(mappingRuleService.update(anyString(), eq(MARC_HOLDING), eq(TENANT_ID)))
      .thenReturn(Future.succeededFuture());

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(mappingRuleService).update(rulesCaptor.capture(), eq(MARC_HOLDING), eq(TENANT_ID));
    assertThat(rulesCaptor.getValue()).isEqualTo(EXPECTED_RULES);
  }

  @DisplayName("should not update rules when no mapping rules exist")
  @Test
  void shouldNotUpdateRules_whenNoRulesExist() {
    // given
    givenNoRules(MARC_HOLDING);

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(mappingRuleService, never()).update(any(), any(), any());
    verify(mappingRuleService, never()).internalUpdate(any(), any(), any());
  }
}
