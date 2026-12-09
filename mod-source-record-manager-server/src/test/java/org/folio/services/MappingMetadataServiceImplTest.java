package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.util.Optional;
import java.util.UUID;
import org.folio.dao.MappingParamsSnapshotDao;
import org.folio.dao.MappingRulesSnapshotDao;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.mappers.processor.MappingParametersProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@ExtendWith(VertxExtension.class)
class MappingMetadataServiceImplTest {

  private static final int CACHE_EXPIRATION_TIME = 3600;
  private static final int CACHE_MAX_SIZE = 20;

  @Mock
  private MappingParametersProvider mappingParametersProvider;
  @Mock
  private MappingRuleService mappingRuleService;
  @Mock
  private MappingRulesSnapshotDao mappingRulesSnapshotDao;
  @Mock
  private MappingParamsSnapshotDao mappingParamsSnapshotDao;
  private MappingMetadataServiceImpl service;

  private AutoCloseable mocks;

  @BeforeEach
  void setUp() {
    mocks = MockitoAnnotations.openMocks(this);
    service = new MappingMetadataServiceImpl(
      mappingParametersProvider,
      mappingRuleService,
      mappingRulesSnapshotDao,
      mappingParamsSnapshotDao,
      CACHE_EXPIRATION_TIME,
      CACHE_MAX_SIZE);
  }

  @AfterEach
  void tearDown() throws Exception {
    mocks.close();
  }

  @DisplayName("should read snapshots from DB only once when mapping metadata is requested repeatedly")
  @Test
  void shouldReadSnapshotsOnce_whenMetadataIsRequestedRepeatedly(VertxTestContext context) {
    // given
    String jobExecutionId = UUID.randomUUID().toString();
    String tenantId = UUID.randomUUID().toString();
    ConnectionParams params = connectionParamsOf(tenantId);
    stubSnapshotsAndTheirSources(jobExecutionId, tenantId, params);
    // when // then
    service.getMappingMetadataDto(jobExecutionId, params)
      .compose(dto -> {
        assertThat(dto).isNotNull();
        verifySnapshotsReadOnce(jobExecutionId, tenantId);
        return service.saveMappingRulesSnapshot(jobExecutionId, Record.RecordType.MARC_BIB.toString(), tenantId);
      })
      .compose(ar -> service.getMappingMetadataDto(jobExecutionId, params))
      .compose(dto -> {
        assertThat(dto).isNotNull();
        verifySnapshotsReadOnce(jobExecutionId, tenantId);
        return service.saveMappingParametersSnapshot(jobExecutionId, params);
      })
      .compose(ar -> service.getMappingMetadataDto(jobExecutionId, params))
      .onComplete(context.succeeding(dto -> context.verify(() -> {
        assertThat(dto).isNotNull();
        verifySnapshotsReadOnce(jobExecutionId, tenantId);
        verifySourcesCalledOnce(tenantId, params);
        context.completeNow();
      })));
  }

  @DisplayName("should fail to save mapping rules snapshot when rules are not found")
  @Test
  void shouldFail_whenMappingRulesNotFound(VertxTestContext context) {
    // given
    String jobExecutionId = UUID.randomUUID().toString();
    String tenantId = UUID.randomUUID().toString();
    when(mappingRuleService.get(eq(org.folio.Record.RecordType.MARC_BIB), eq(tenantId)))
      .thenReturn(Future.succeededFuture(Optional.empty()));

    // when
    var future = service.saveMappingRulesSnapshot(jobExecutionId, Record.RecordType.MARC_BIB.toString(), tenantId);

    // then
    future.onComplete(context.failing(cause -> context.verify(() -> {
      assertThat(cause).hasMessage(String.format("Mapping rules are not found for tenant id '%s'", tenantId));
      context.completeNow();
    })));
  }

  private void verifySnapshotsReadOnce(String jobExecutionId, String tenantId) {
    verify(mappingParamsSnapshotDao).getByJobExecutionId(jobExecutionId, tenantId);
    verify(mappingRulesSnapshotDao).getByJobExecutionId(jobExecutionId, tenantId);
  }

  private void stubSnapshotsAndTheirSources(String jobExecutionId, String tenantId, ConnectionParams params) {
    JsonObject jsonObject = new JsonObject();
    MappingParameters mappingParameters = new MappingParameters();
    // Mock DAO calls that happen on the first, cache-miss call
    when(mappingParamsSnapshotDao.getByJobExecutionId(any(), any()))
      .thenReturn(Future.succeededFuture(Optional.of(mappingParameters)));
    when(mappingRulesSnapshotDao.getByJobExecutionId(jobExecutionId, tenantId))
      .thenReturn(Future.succeededFuture(Optional.of(jsonObject)));

    // Mock DAO calls for SAVE operations
    when(mappingParamsSnapshotDao.save(any(MappingParameters.class), anyString(), anyString()))
      .thenReturn(Future.succeededFuture(UUID.randomUUID().toString()));
    when(mappingRulesSnapshotDao.save(any(JsonObject.class), anyString(), anyString()))
      .thenReturn(Future.succeededFuture(UUID.randomUUID().toString()));

    // Mock provider/service calls for save operations
    when(mappingParametersProvider.get(any(), eq(params)))
      .thenReturn(Future.succeededFuture(mappingParameters));
    when(mappingRuleService.get(eq(org.folio.Record.RecordType.MARC_BIB), eq(tenantId)))
      .thenReturn(Future.succeededFuture(Optional.of(jsonObject)));
  }

  private static ConnectionParams connectionParamsOf(String tenantId) {
    ConnectionParams params = mock(ConnectionParams.class);
    when(params.getTenantId()).thenReturn(tenantId);
    return params;
  }

  private void verifySourcesCalledOnce(String tenantId, ConnectionParams params) {
    verify(mappingParametersProvider).get(any(), eq(params));
    verify(mappingRuleService).get(org.folio.Record.RecordType.MARC_BIB, tenantId);
  }
}
