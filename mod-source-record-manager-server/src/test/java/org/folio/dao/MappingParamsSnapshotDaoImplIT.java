package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.json.Json;
import io.vertx.junit5.VertxTestContext;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MappingParamsSnapshotDaoImplIT extends AbstractIntegrationTest {

  private static final String MARC_PARAMS_PATH = "src/test/resources/org/folio/services/marc_mapping_params.json";

  private MappingParamsSnapshotDao mappingParamsSnapshotDao;
  private MappingParameters mappingParameters;

  @BeforeEach
  void setUp() {
    mappingParamsSnapshotDao = new MappingParamsSnapshotDaoImpl(new PostgresClientFactory(vertx));
    mappingParameters = Json.decodeValue(TestResources.readString(MARC_PARAMS_PATH), MappingParameters.class);
  }

  @DisplayName("should succeed on snapshot save when mapping parameters snapshot with same job id exists")
  @Test
  void shouldSucceedOnSnapshotSave_whenSnapshotWithSameJobIdExists(VertxTestContext context) {
    // given
    var createdJobExecutions = constructAndPostInitJobExecutionRqDto(1).getJobExecutions();
    assertThat(createdJobExecutions).hasSize(1);
    var jobExecutionId = createdJobExecutions.getFirst().getId();

    // when & then
    mappingParamsSnapshotDao.save(mappingParameters, jobExecutionId, TENANT_ID)
      .compose(saved -> mappingParamsSnapshotDao.save(mappingParameters, jobExecutionId, TENANT_ID))
      .onComplete(context.succeeding(savedId -> context.verify(() -> {
        assertThat(savedId).isEqualTo(jobExecutionId);
        context.completeNow();
      })));
  }
}
