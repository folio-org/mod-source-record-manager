package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxTestContext;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MappingRulesSnapshotDaoImplIT extends AbstractIntegrationTest {

  private static final String MARC_BIB_RULES_PATH = "src/test/resources/org/folio/services/marc_bib_rules.json";

  private MappingRulesSnapshotDao mappingRulesSnapshotDao;
  private JsonObject mappingRules;

  @BeforeEach
  void setUp() {
    mappingRulesSnapshotDao = new MappingRulesSnapshotDaoImpl(new PostgresClientFactory(vertx));
    mappingRules = new JsonObject(TestResources.readString(MARC_BIB_RULES_PATH));
  }

  @DisplayName("should succeed on snapshot save when mapping rules snapshot with same job id exists")
  @Test
  void shouldSucceedOnSnapshotSave_whenSnapshotWithSameJobIdExists(VertxTestContext context) {
    // given
    var createdJobExecutions = constructAndPostInitJobExecutionRqDto(1).getJobExecutions();
    assertThat(createdJobExecutions).hasSize(1);
    var jobExecutionId = createdJobExecutions.getFirst().getId();

    // when & then
    mappingRulesSnapshotDao.save(mappingRules, jobExecutionId, TENANT_ID)
      .compose(saved -> mappingRulesSnapshotDao.save(mappingRules, jobExecutionId, TENANT_ID))
      .onComplete(context.succeeding(savedId -> context.verify(() -> {
        assertThat(savedId).isEqualTo(jobExecutionId);
        context.completeNow();
      })));
  }
}
