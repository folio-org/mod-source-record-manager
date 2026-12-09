package org.folio.dao;

import static java.lang.String.format;
import static org.folio.rest.persist.PostgresClient.convertToPsqlStandard;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.springframework.stereotype.Repository;

@Log4j2
@Repository
@RequiredArgsConstructor
public class MappingParamsSnapshotDaoImpl implements MappingParamsSnapshotDao {

  private static final String TABLE_NAME = "mapping_params_snapshots";
  private static final String SELECT_QUERY = "SELECT params FROM %s.%s WHERE job_execution_id = $1";
  private static final String INSERT_SQL =
    "INSERT INTO %s.%s (job_execution_id, params, saved_timestamp) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING";
  private static final String DELETE_BY_JOB_EXECUTION_ID_QUERY = "DELETE FROM %s.%s WHERE job_execution_id = $1";
  private static final String PARAMS_FIELD = "params";
  private final PostgresClientFactory pgClientFactory;

  @Override
  public Future<Optional<MappingParameters>> getByJobExecutionId(String jobExecutionId, String tenantId) {
    Promise<RowSet<Row>> promise = Promise.promise();
    String query = format(SELECT_QUERY, convertToPsqlStandard(tenantId), TABLE_NAME);
    Tuple queryParams = Tuple.of(UUID.fromString(jobExecutionId));
    pgClientFactory.createInstance(tenantId).selectRead(query, queryParams, promise::handle);
    return promise.future().map(resultSet -> {
      if (resultSet.rowCount() == 0 || resultSet.iterator().next().getValue(PARAMS_FIELD) == null) {
        return Optional.empty();
      } else {
        MappingParameters rules =
          resultSet.iterator().next().getJsonObject(PARAMS_FIELD).mapTo(MappingParameters.class);
        return Optional.of(rules);
      }
    });
  }

  @Override
  public Future<String> save(MappingParameters params, String jobExecutionId, String tenantId) {
    log.trace("save:: Saving mapping parameters for jobExecution {}", jobExecutionId);
    try {
      String query = format(INSERT_SQL, convertToPsqlStandard(tenantId), TABLE_NAME);
      Tuple queryParams = Tuple.of(
        UUID.fromString(jobExecutionId),
        JsonObject.mapFrom(params),
        LocalDateTime.now()
      );
      return pgClientFactory.createInstance(tenantId).execute(query, queryParams)
        .onFailure(e ->
          log.warn("save:: Failed to save MappingParamsSnapshot entity, jobExecutionId: {}", jobExecutionId, e))
        .map(jobExecutionId);
    } catch (Exception e) {
      log.warn("save:: Error saving MappingParamsSnapshot entity, jobExecutionId: {}", jobExecutionId, e);
      return Future.failedFuture(e);
    }
  }

  @Override
  public Future<Boolean> delete(String jobExecutionId, String tenantId) {
    log.trace("delete:: Deleting jobExecution {} for tenant {}", jobExecutionId, tenantId);
    String query = format(DELETE_BY_JOB_EXECUTION_ID_QUERY, convertToPsqlStandard(tenantId), TABLE_NAME);
    Tuple queryParams = Tuple.of(UUID.fromString(jobExecutionId));
    return pgClientFactory.createInstance(tenantId).execute(query, queryParams)
      .map(updateResult -> updateResult.rowCount() == 1);
  }
}
