package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.junit5.VertxTestContext;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MappingRuleDaoImplIT extends AbstractIntegrationTest {

  @DisplayName("should return empty rules when record type is null")
  @Test
  void shouldReturnEmptyRules_whenRecordTypeIsNull(VertxTestContext context) {
    // given
    var mappingRuleDao = new MappingRuleDaoImpl(new PostgresClientFactory(vertx));

    // when & then
    mappingRuleDao.get(null, TENANT_ID)
      .onComplete(context.succeeding(rules -> context.verify(() -> {
        assertThat(rules).isEmpty();
        context.completeNow();
      })));
  }
}
