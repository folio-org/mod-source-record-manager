package org.folio.services.migration.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import java.util.Optional;
import org.folio.Record.RecordType;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.services.MappingRuleService;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
abstract class AbstractMappingRulesMigrationTest {

  static final String TENANT_ID = "test";

  @Mock
  MappingRuleService mappingRuleService;
  @Captor
  ArgumentCaptor<String> rulesCaptor;

  static String readEncodedRules(String path) {
    return new JsonObject(TestResources.readString(path)).encode();
  }

  void givenExistingRules(RecordType recordType, JsonObject rules) {
    when(mappingRuleService.get(recordType, TENANT_ID)).thenReturn(Future.succeededFuture(Optional.of(rules)));
  }

  void givenNoRules(RecordType recordType) {
    when(mappingRuleService.get(recordType, TENANT_ID)).thenReturn(Future.succeededFuture(Optional.empty()));
  }

  void givenInternalUpdateSucceeds(RecordType recordType) {
    when(mappingRuleService.internalUpdate(anyString(), eq(recordType), eq(TENANT_ID)))
      .thenReturn(Future.succeededFuture());
  }

  String captureInternallyUpdatedRules(RecordType recordType) {
    verify(mappingRuleService).internalUpdate(rulesCaptor.capture(), eq(recordType), eq(TENANT_ID));
    return rulesCaptor.getValue();
  }

  void assertRulesUpdated(Future<Void> result, RecordType recordType, String expectedRules) {
    assertThat(result.succeeded()).isTrue();
    assertThat(captureInternallyUpdatedRules(recordType)).isEqualTo(expectedRules);
  }
}
