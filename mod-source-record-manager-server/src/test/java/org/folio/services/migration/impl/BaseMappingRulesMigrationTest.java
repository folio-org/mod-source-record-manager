package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.Record.RecordType.MARC_AUTHORITY;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.folio.Record;
import org.folio.services.MappingRuleService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class BaseMappingRulesMigrationTest {

  private static final String TENANT_ID = "test";
  private static final String UPDATED_RULES = "updated rules";
  private static final String TAG = "tag";
  private static final String TARGET = "target";
  private static final int ORDER = 1;
  private static final String DESCRIPTION = "some-description";
  private static final UUID MIGRATION_ID = UUID.randomUUID();

  private final MappingRuleService mappingRuleService = mock(MappingRuleService.class);
  private final TestBaseMappingRulesMigration migration = new TestBaseMappingRulesMigration(MARC_AUTHORITY,
    ORDER, DESCRIPTION, MIGRATION_ID, mappingRuleService);

  @DisplayName("should not update rules when no mapping rules exist")
  @Test
  void shouldNotUpdateRules_whenNoRulesExist() {
    // given
    when(mappingRuleService.get(MARC_AUTHORITY, TENANT_ID))
      .thenReturn(Future.succeededFuture(Optional.empty()));

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(mappingRuleService, never()).internalUpdate(anyString(), eq(MARC_AUTHORITY), eq(TENANT_ID));
  }

  @DisplayName("should save updated rules when mapping rules exist")
  @Test
  void shouldSaveUpdatedRules_whenRulesExist() {
    // given
    when(mappingRuleService.get(MARC_AUTHORITY, TENANT_ID))
      .thenReturn(Future.succeededFuture(Optional.of(new JsonObject())));
    when(mappingRuleService.internalUpdate(UPDATED_RULES, MARC_AUTHORITY, TENANT_ID))
      .thenReturn(Future.succeededFuture());

    // when
    var result = migration.migrate(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(mappingRuleService).internalUpdate(UPDATED_RULES, MARC_AUTHORITY, TENANT_ID);
  }

  @DisplayName("should return the order given to the constructor")
  @Test
  void shouldReturnOrder_whenRequested() {
    // when
    var order = migration.getOrder();

    // then
    assertThat(order).isEqualTo(ORDER);
  }

  @DisplayName("should return the description given to the constructor")
  @Test
  void shouldReturnDescription_whenRequested() {
    // when
    var description = migration.getDescription();

    // then
    assertThat(description).isEqualTo(DESCRIPTION);
  }

  @DisplayName("should add field when tag does not exist")
  @Test
  void shouldAddField_whenTagDoesNotExist() {
    // given
    var rules = spy(new JsonObject());
    var field = new JsonObject();

    // when
    migration.addFieldIfNotExists(rules, TAG, field);

    // then
    verify(rules).put(TAG, JsonArray.of(field));
  }

  @DisplayName("should not add field when tag already exists")
  @Test
  void shouldNotAddField_whenTagExists() {
    // given
    var rules = spy(new JsonObject().put(TAG, new JsonObject()));
    var field = new JsonObject();

    // when
    migration.addFieldIfNotExists(rules, TAG, field);

    // then
    verify(rules, never()).put(TAG, JsonArray.of(field));
  }

  @DisplayName("should create field from target, description, subfields and rules")
  @Test
  void shouldCreateField_whenAllPartsGiven() {
    // given
    var target = "some target";
    var description = "some description";
    var subfields = new JsonArray();
    var rules = new JsonArray();

    // when
    var field = migration.createField(target, description, subfields, rules);

    // then
    assertThat(field.getString(TARGET)).isEqualTo(target);
    assertThat(field.getString("description")).isEqualTo(description);
    assertThat(field.getJsonArray("subfield")).isEqualTo(subfields);
    assertThat(field.getJsonArray("rules")).isEqualTo(rules);
  }

  @DisplayName("should sort rules by tag when tags are unordered")
  @Test
  void shouldSortRulesByTag_whenTagsAreUnordered() {
    // given
    var namedEventTag = "147";
    var namedEventFields = JsonArray.of(new JsonObject().put(TARGET, "namedEvent"));
    var generalSubdivisionTag = "180";
    var generalSubdivisionFields = JsonArray.of(new JsonObject().put(TARGET, "generalSubdivision"));
    var rules = new JsonObject();
    rules.put(generalSubdivisionTag, generalSubdivisionFields);
    rules.put(namedEventTag, namedEventFields);

    // when
    var sortedRules = migration.sortRules(rules);

    // then
    var sortedTags = sortedRules.stream()
      .map(Map.Entry::getKey)
      .toList();
    var sortedFields = sortedRules.stream()
      .map(Map.Entry::getValue)
      .toList();
    assertThat(sortedTags).isEqualTo(List.of(namedEventTag, generalSubdivisionTag));
    assertThat(sortedFields).isEqualTo(List.of(namedEventFields, generalSubdivisionFields));
  }

  private static final class TestBaseMappingRulesMigration extends BaseMappingRulesMigration {

    private TestBaseMappingRulesMigration(Record.RecordType recordType, int order, String description,
                                          UUID migrationId, MappingRuleService mappingRuleService) {
      super(recordType, order, description, migrationId, mappingRuleService);
    }

    @Override
    protected String updateRules(JsonObject rules) {
      return UPDATED_RULES;
    }
  }
}
