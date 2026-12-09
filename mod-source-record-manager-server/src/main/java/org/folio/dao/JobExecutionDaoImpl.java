package org.folio.dao;

import static java.lang.String.format;
import static java.util.Objects.nonNull;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.folio.dao.IncomingRecordDaoImpl.INCOMING_RECORDS_TABLE;
import static org.folio.dao.util.JobExecutionDatabaseConstants.COMPLETED_DATE_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.CURRENTLY_PROCESSED_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.ERROR_STATUS_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.FILE_NAME_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.FIRST_NAME_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.GET_BY_ID_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.GET_CHILDREN_JOBS_BY_PARENT_ID_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.GET_JOBS_NOT_PARENT_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.GET_RELATED_JOB_PROFILES_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.GET_UNIQUE_USERS;
import static org.folio.dao.util.JobExecutionDatabaseConstants.HRID_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.ID_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.INSERT_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_PART_NUMBER;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_PROFILE_COMPOSITE_DATA;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_PROFILE_DATA_TYPE_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_PROFILE_HIDDEN_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_PROFILE_ID_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_PROFILE_NAME_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_USER_FIRST_NAME_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.JOB_USER_LAST_NAME_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.LAST_NAME_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.PARENT_ID_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.PROFILE_SNAPSHOT_WRAPPER_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.PROGRESS_CURRENT_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.PROGRESS_TOTAL_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.SOURCE_PATH_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.STARTED_DATE_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.STATUS_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.SUBORDINATION_TYPE_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.TOTAL_COUNT_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.TOTAL_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.TOTAL_JOB_PARTS;
import static org.folio.dao.util.JobExecutionDatabaseConstants.TOTAL_RECORDS_IN_FILE;
import static org.folio.dao.util.JobExecutionDatabaseConstants.UI_STATUS_FIELD;
import static org.folio.dao.util.JobExecutionDatabaseConstants.UPDATE_BY_IDS_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.UPDATE_PROGRESS_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.UPDATE_SQL;
import static org.folio.dao.util.JobExecutionDatabaseConstants.USER_ID_FIELD;
import static org.folio.rest.persist.PostgresClient.convertToPsqlStandard;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.NotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.text.StrSubstitutor;
import org.folio.dao.util.DbUtil;
import org.folio.dao.util.JobExecutionMutator;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dao.util.SortField;
import org.folio.rest.jaxrs.model.DeleteJobExecutionsResp;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionCompositeDetailDto;
import org.folio.rest.jaxrs.model.JobExecutionCompositeDetailsDto;
import org.folio.rest.jaxrs.model.JobExecutionDetail;
import org.folio.rest.jaxrs.model.JobExecutionDto;
import org.folio.rest.jaxrs.model.JobExecutionDto.SubordinationType;
import org.folio.rest.jaxrs.model.JobExecutionDtoCollection;
import org.folio.rest.jaxrs.model.JobExecutionUserInfo;
import org.folio.rest.jaxrs.model.JobExecutionUserInfoCollection;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.JobProfileInfoCollection;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.Progress;
import org.folio.rest.jaxrs.model.RunBy;
import org.folio.rest.persist.Conn;
import org.folio.rest.persist.PostgresClient;
import org.springframework.stereotype.Repository;

/**
 * Implementation for the JobExecutionDao, works with PostgresClient to access data.
 *
 * @see JobExecution
 * @see JobExecutionDao
 * @see org.folio.rest.persist.PostgresClient
 */
@Log4j2
@Repository
@RequiredArgsConstructor
public class JobExecutionDaoImpl implements JobExecutionDao {

  private static final String GET_JOB_EXECUTION_HR_ID = "SELECT nextval('%s.job_execution_hr_id_sequence')";
  //Below constants are used for building db query related to job execution deletions
  private static final String ID = "id";
  private static final String IS_DELETED = "is_deleted";
  private static final String RETURNING_FIELD_NAMES = "returningFieldNames";
  private static final String SET_CONDITIONAL_FIELD_VALUES = "setConditionalFieldValues";
  private static final String SET_CONDITIONAL_FIELD_NAME = "setConditionalFieldName";
  private static final String SET_FIELD_VALUE = "setFieldValue";
  private static final String SET_FIELD_NAME = "setFieldName";
  private static final String TENANT_NAME = "tenantName";
  private static final String TRUE = "true";
  private static final String DB_TABLE_NAME_FIELD = "tableName";
  private static final String SELECT_IDS_FOR_DELETION = """
    SELECT id
    FROM %s.%s
    WHERE is_deleted = true and completed_date <= $1;
    """;
  private static final String DELETE_FROM_RELATED_TABLE = "DELETE from %s.%s where job_execution_id = ANY ($1)";
  private static final String DELETE_FROM_RELATED_TABLE_DEPRECATED_NAMING =
    "DELETE from %s.%s where jobexecutionid = ANY ($1)";
  private static final String DELETE_FROM_JOB_EXECUTION_TABLE = "DELETE from %s.%s where id = ANY ($1)";
  private static final String JOB_EXECUTION_SOURCE_CHUNKS_TABLE_NAME = "job_execution_source_chunks";
  private static final String JOURNAL_RECORDS_TABLE_NAME = "journal_records";
  private static final String JOB_PROFILE_COMPOSITE_DATA_STATUS = "status";
  private static final String JOB_PROFILE_COMPOSITE_DATA_TOTAL_RECORDS_COUNT = "total_records_count";
  private static final String JOB_PROFILE_COMPOSITE_DATA_CURRENTLY_PROCESSED = "currently_processed";
  private static final String TABLE_NAME = "job_execution";
  private static final String PROGRESS_TABLE_NAME = "job_execution_progress";
  private static final String ORDER_BY_PROGRESS_TOTAL = "COALESCE(p.total_records_count, progress_total)";
  private static final Set<String> CASE_INSENSITIVE_SORTABLE_FIELDS =
    Set.of("file_name", "job_profile_name", "job_user_first_name", "job_user_last_name");
  private final PostgresClientFactory pgClientFactory;

  @Override
  public Future<JobExecutionDtoCollection> getJobExecutionsWithoutParentMultiple(JobExecutionFilter filter,
                                                                                 List<SortField> sortFields, int offset,
                                                                                 int limit, String tenantId) {
    Promise<RowSet<Row>> promise = Promise.promise();
    try {
      String filterCriteria = filter.buildCriteria();
      String orderByClause = buildOrderByClause(sortFields);
      String jobTable = formatFullTableName(tenantId, TABLE_NAME);
      String progressTable = formatFullTableName(tenantId, PROGRESS_TABLE_NAME);
      String query =
        format(GET_JOBS_NOT_PARENT_SQL, jobTable, filterCriteria, jobTable, progressTable, jobTable, progressTable,
          filterCriteria, orderByClause);

      pgClientFactory.createInstance(tenantId).selectRead(query, Tuple.of(limit, offset), promise::handle);
    } catch (Exception e) {
      log.warn("getJobExecutionsWithoutParentMultiple:: Error while getting Logs", e);
      promise.fail(e);
    }
    return promise.future().map(this::mapToJobExecutionDtoCollection);
  }

  @Override
  public Future<String> save(JobExecution jobExecution, String tenantId) {
    Promise<RowSet<Row>> promise = Promise.promise();
    String preparedQuery = String.format(GET_JOB_EXECUTION_HR_ID, PostgresClient.convertToPsqlStandard(tenantId));
    pgClientFactory.createInstance(tenantId).select(preparedQuery, getHrIdAr -> {
      if (getHrIdAr.succeeded() && getHrIdAr.result().iterator().hasNext()) {
        jobExecution.setHrId(getHrIdAr.result().iterator().next().getInteger(0));
        String query = format(INSERT_SQL, convertToPsqlStandard(tenantId), TABLE_NAME);
        pgClientFactory.createInstance(tenantId).execute(query, mapToTuple(jobExecution), promise::handle);
      } else {
        promise.fail(getHrIdAr.cause());
      }
    });
    return promise.future().map(jobExecution.getId());
  }

  @Override
  public Future<JobExecution> updateJobExecution(JobExecution jobExecution, String tenantId) {
    String errorMessage = String.format("JobExecution with id '%s' was not found", jobExecution.getId());
    try {
      String preparedQuery = format(UPDATE_SQL, formatFullTableName(tenantId, TABLE_NAME));
      Tuple queryParams = mapToTuple(jobExecution);
      return pgClientFactory.createInstance(tenantId).execute(preparedQuery, queryParams)
        .compose(rowSet -> rowSet.rowCount() != 1
                           ? Future.failedFuture(new NotFoundException(errorMessage))
                           : Future.succeededFuture(jobExecution));
    } catch (Exception e) {
      log.warn("updateJobExecution:: Error updating jobExecution", e);
      return Future.failedFuture(e);
    }
  }

  @Override
  public Future<JobExecutionDtoCollection> getChildrenJobExecutionsByParentId(String parentId, int offset, int limit,
                                                                              String tenantId) {
    Promise<RowSet<Row>> promise = Promise.promise();
    try {
      String jobTable = formatFullTableName(tenantId, TABLE_NAME);
      String progressTable = formatFullTableName(tenantId, PROGRESS_TABLE_NAME);
      String sql = format(GET_CHILDREN_JOBS_BY_PARENT_ID_SQL, jobTable, jobTable, progressTable);
      Tuple queryParams = Tuple.of(UUID.fromString(parentId), limit, offset);
      pgClientFactory.createInstance(tenantId).selectRead(sql, queryParams, promise::handle);
    } catch (Exception e) {
      log.warn("getChildrenJobExecutionsByParentId:: Error getting jobExecutions by parent id", e);
      promise.fail(e);
    }
    return promise.future().map(this::mapToJobExecutionDtoCollection);
  }

  @Override
  public Future<Optional<JobExecution>> getJobExecutionById(String id, String tenantId) {
    Promise<RowSet<Row>> promise = Promise.promise();
    try {
      String jobTable = formatFullTableName(tenantId, TABLE_NAME);
      String query = format(GET_BY_ID_SQL, jobTable);
      pgClientFactory.createInstance(tenantId).select(query, Tuple.of(UUID.fromString(id)), promise::handle);
    } catch (Exception e) {
      log.warn("getJobExecutionById:: Error getting jobExecution by id", e);
      promise.fail(e);
    }
    return promise.future().map(rowSet -> rowSet.rowCount() == 0 ? Optional.empty()
                                                                 : Optional.of(
                                                                   mapRowToJobExecution(rowSet.iterator().next())));
  }

  @Override
  public Future<Void> updateJobExecutionProgress(Conn connection, Progress progress, String tenantId) {
    String errorMessage =
      String.format("JobExecution with id '%s' was not found during progress update", progress.getJobExecutionId());
    try {
      String preparedQuery = format(UPDATE_PROGRESS_SQL, formatFullTableName(tenantId, TABLE_NAME));
      Tuple queryParams = Tuple.of(progress.getJobExecutionId(), progress.getCurrent(), progress.getTotal());
      return connection.execute(preparedQuery, queryParams)
        .compose(rowSet -> rowSet.rowCount() != 1
                           ? Future.failedFuture(new NotFoundException(errorMessage)) : Future.succeededFuture());
    } catch (Exception e) {
      log.warn("updateJobExecutionProgress:: Error updating jobExecution progress, jobId: {}",
        progress.getJobExecutionId(), e);
      return Future.failedFuture(e);
    }
  }

  @Override
  public Future<JobExecution> updateBlocking(String jobExecutionId, JobExecutionMutator mutator, String tenantId) {
    log.debug("updateBlocking:: Starting transaction for jobExecutionId={}", jobExecutionId);

    return pgClientFactory.createInstance(tenantId)
      .withTrans(connection -> {
        log.debug("updateBlocking:: Transaction started for jobExecutionId={}", jobExecutionId);
        String selectForUpdate = format("SELECT * FROM %s WHERE id = $1 AND is_deleted = false LIMIT 1 FOR UPDATE",
          formatFullTableName(tenantId, TABLE_NAME));
        return connection.execute(selectForUpdate, Tuple.of(jobExecutionId))
          .compose(rowSet -> mutateSelectedJobExecution(rowSet, jobExecutionId, mutator))
          .compose(jobExecution -> {
            log.debug("updateBlocking:: Mutated JobExecution, jobExecutionId={}", jobExecutionId);
            String preparedQuery = format(UPDATE_SQL, formatFullTableName(tenantId, TABLE_NAME));
            Tuple queryParams = mapToTuple(jobExecution);
            return connection.execute(preparedQuery, queryParams).map(jobExecution);
          });
      }).onSuccess(v ->
        log.debug("updateBlocking:: Transaction completed successfully for jobExecutionId={}", jobExecutionId))
      .onFailure(e ->
        log.warn("updateBlocking:: Error updating jobExecution, jobExecutionId={}", jobExecutionId, e));
  }

  @Override
  public Future<DeleteJobExecutionsResp> softDeleteJobExecutionsByIds(List<String> ids, String tenantId) {
    try {
      Map<String, String> data = new HashMap<>();
      data.put(TENANT_NAME, convertToPsqlStandard(tenantId));
      data.put(DB_TABLE_NAME_FIELD, TABLE_NAME);
      data.put(SET_FIELD_NAME, IS_DELETED);
      data.put(SET_FIELD_VALUE, TRUE);
      data.put(SET_CONDITIONAL_FIELD_NAME, ID);
      data.put(SET_CONDITIONAL_FIELD_VALUES, String.join("','", ids));
      data.put(RETURNING_FIELD_NAMES, ID + "," + IS_DELETED);
      String query = StrSubstitutor.replace(UPDATE_BY_IDS_SQL, data);

      return pgClientFactory.createInstance(tenantId).execute(query)
        .map(this::mapRowSetToDeleteChangeManagerJobExeResp);
    } catch (Exception e) {
      log.warn("softDeleteJobExecutionsByIds:: Error deleting jobExecution by ids {}, ", ids, e);
      return Future.failedFuture(e);
    }
  }

  @Override
  public Future<JobProfileInfoCollection> getRelatedJobProfiles(int offset, int limit, String tenantId) {
    Promise<RowSet<Row>> promise = Promise.promise();
    try {
      String jobTable = formatFullTableName(tenantId, TABLE_NAME);
      String query = format(GET_RELATED_JOB_PROFILES_SQL, jobTable);
      pgClientFactory.createInstance(tenantId).selectRead(query, Tuple.of(limit, offset), promise::handle);
    } catch (Exception e) {
      log.warn("getRelatedJobProfiles:: Error getting related Job Profiles", e);
      promise.fail(e);
    }
    return promise.future().map(this::mapRowToJobProfileInfoCollection);
  }

  @Override
  public Future<JobExecutionUserInfoCollection> getRelatedUsersInfo(int offset, int limit, String tenantId) {
    Promise<RowSet<Row>> promise = Promise.promise();
    try {
      String tableName = formatFullTableName(tenantId, TABLE_NAME);
      String query = format(GET_UNIQUE_USERS, tableName);
      pgClientFactory.createInstance(tenantId).selectRead(query, Tuple.of(limit, offset), promise::handle);
    } catch (Exception e) {
      log.warn("getRelatedUsersInfo:: Error getting unique users ", e);
      promise.fail(e);
    }
    return promise.future().map(this::mapRowToJobExecutionUserInfoCollection);
  }

  @Override
  public Future<Boolean> hardDeleteJobExecutions(long diffNumberOfDays, String tenantId) {
    PostgresClient postgresClient = pgClientFactory.createInstance(tenantId);
    return DbUtil.executeInTransaction(postgresClient, connection ->
      fetchJobExecutionIdsConsideredForDeleting(tenantId, diffNumberOfDays, connection)
        .compose(rowSet -> {
          if (rowSet.rowCount() < 1) {
            log.info("hardDeleteJobExecutions:: Jobs marked as deleted and older than {} days not found",
              diffNumberOfDays);
            return Future.succeededFuture();
          }
          return mapRowsetValuesToListOfString(rowSet);
        })
        .compose(jobExecutionIds -> deleteJobExecutionsWithRelatedData(jobExecutionIds, connection, tenantId)));
  }

  private Future<JobExecution> mutateSelectedJobExecution(RowSet<Row> rowSet, String jobExecutionId,
                                                          JobExecutionMutator mutator) {
    if (rowSet.rowCount() != 1) {
      String errorMessage = String.format("updateBlocking:: JobExecution not found for id %s", jobExecutionId);
      log.error(errorMessage);
      throw new NotFoundException(errorMessage);
    }
    JobExecution existingJobExecution = mapRowToJobExecution(rowSet.iterator().next());
    log.debug("updateBlocking:: Retrieved JobExecution for update, "
              + "jobExecutionId={} with subordinationType={} and status={}",
      jobExecutionId, existingJobExecution.getSubordinationType().value(),
      existingJobExecution.getStatus().value());
    if (existingJobExecution.getSubordinationType() == JobExecution.SubordinationType.COMPOSITE_PARENT
        && existingJobExecution.getStatus() == JobExecution.Status.COMMITTED) {
      var errorMessage = String.format("updateBlocking:: JobExecution is COMPOSITE_PARENT "
                                       + "and already with COMMITTED status, "
                                       + "skipping update, jobExecutionId=%s", jobExecutionId);
      log.warn(errorMessage);
      return Future.failedFuture(new BadRequestException(errorMessage));
    }
    return mutator.mutate(existingJobExecution);
  }

  private Future<Boolean> deleteJobExecutionsWithRelatedData(List<String> jobExecutionIds, Conn connection,
                                                             String tenantId) {
    if (CollectionUtils.isEmpty(jobExecutionIds)) {
      return Future.succeededFuture();
    }

    UUID[] uuids = jobExecutionIds.stream().map(UUID::fromString).toArray(UUID[]::new);

    return Future.all(
        deleteFromRelatedTable(PROGRESS_TABLE_NAME, uuids, connection, tenantId),
        deleteFromRelatedTableWithDeprecatedNaming(JOB_EXECUTION_SOURCE_CHUNKS_TABLE_NAME, uuids, connection,
          tenantId),
        deleteFromRelatedTable(JOURNAL_RECORDS_TABLE_NAME, uuids, connection, tenantId),
        deleteFromRelatedTable(INCOMING_RECORDS_TABLE, uuids, connection, tenantId)
      ).compose(v -> deleteFromJobExecutionTable(uuids, connection, tenantId))
      .map(true);
  }

  private JobExecutionUserInfoCollection mapRowToJobExecutionUserInfoCollection(RowSet<Row> rowSet) {
    JobExecutionUserInfoCollection jobExecutionUserInfoCollection =
      new JobExecutionUserInfoCollection().withTotalRecords(0);
    for (Row row : rowSet) {
      jobExecutionUserInfoCollection.getJobExecutionUsersInfo().add(mapRowToJobExecutionUserInfoDto(row));
      jobExecutionUserInfoCollection.setTotalRecords(row.getInteger(TOTAL_COUNT_FIELD));
    }
    return jobExecutionUserInfoCollection;
  }

  private JobExecutionUserInfo mapRowToJobExecutionUserInfoDto(Row row) {
    JobExecutionUserInfo jobExecutionUserInfo = new JobExecutionUserInfo();
    jobExecutionUserInfo.setUserId(row.getUUID(USER_ID_FIELD).toString());
    jobExecutionUserInfo.setJobUserFirstName(StringUtils.defaultString(row.getString(FIRST_NAME_FIELD)));
    jobExecutionUserInfo.setJobUserLastName(StringUtils.defaultString(row.getString(LAST_NAME_FIELD)));
    return jobExecutionUserInfo;
  }

  private DeleteJobExecutionsResp mapRowSetToDeleteChangeManagerJobExeResp(RowSet<Row> rowSet) {
    DeleteJobExecutionsResp deleteJobExecutionsResp = new DeleteJobExecutionsResp();
    List<JobExecutionDetail> jobExecutionDetails = new ArrayList<>();
    rowSet.forEach(row -> {
      JobExecutionDetail executionLogDetail = new JobExecutionDetail();
      executionLogDetail.setJobExecutionId(row.getUUID(ID).toString());
      executionLogDetail.setIsDeleted(row.getBoolean(IS_DELETED));
      jobExecutionDetails.add(executionLogDetail);
    });
    deleteJobExecutionsResp.setJobExecutionDetails(jobExecutionDetails);
    return deleteJobExecutionsResp;
  }

  private Tuple mapToTuple(JobExecution jobExecution) {
    Tuple tuple = Tuple.of(UUID.fromString(jobExecution.getId()),
      jobExecution.getHrId(),
      UUID.fromString(jobExecution.getParentJobId()),
      jobExecution.getSubordinationType().toString(),
      jobExecution.getSourcePath(),
      jobExecution.getFileName(),
      jobExecution.getProgress() == null ? null : jobExecution.getProgress().getCurrent(),
      jobExecution.getProgress() == null ? null : jobExecution.getProgress().getTotal(),
      jobExecution.getStartedDate() == null ? null : jobExecution.getStartedDate().toInstant().atOffset(ZoneOffset.UTC),
      jobExecution.getCompletedDate() == null ? null
                                              : jobExecution.getCompletedDate().toInstant().atOffset(ZoneOffset.UTC),
      jobExecution.getStatus().toString(),
      jobExecution.getUiStatus().toString(),
      jobExecution.getErrorStatus() == null ? null : jobExecution.getErrorStatus().toString(),
      jobExecution.getRunBy() == null ? null : jobExecution.getRunBy().getFirstName(),
      jobExecution.getRunBy() == null ? null : jobExecution.getRunBy().getLastName(),
      UUID.fromString(jobExecution.getUserId()));
    addJobProfileAndPartValues(tuple, jobExecution);
    return tuple;
  }

  private void addJobProfileAndPartValues(Tuple tuple, JobExecution jobExecution) {
    JobProfileInfo jobProfileInfo = jobExecution.getJobProfileInfo();
    tuple.addValue(jobProfileInfo == null ? null : UUID.fromString(jobProfileInfo.getId()))
      .addValue(jobProfileInfo == null ? null : jobProfileInfo.getName())
      .addValue(nonNull(jobProfileInfo) && nonNull(jobProfileInfo.getDataType())
                ? jobProfileInfo.getDataType().toString() : null)
      .addValue(jobExecution.getJobProfileSnapshotWrapper() == null
                ? null : JsonObject.mapFrom(jobExecution.getJobProfileSnapshotWrapper()))
      .addValue(jobProfileInfo != null && jobProfileInfo.getHidden())
      .addValue(jobExecution.getJobPartNumber())
      .addValue(jobExecution.getTotalJobParts())
      .addValue(jobExecution.getTotalRecordsInFile());
  }

  private JobExecutionDtoCollection mapToJobExecutionDtoCollection(RowSet<Row> rowSet) {
    JobExecutionDtoCollection jobCollection = new JobExecutionDtoCollection().withTotalRecords(0);
    rowSet.iterator().forEachRemaining(row -> {
      jobCollection.getJobExecutions().add(mapRowToJobExecutionDto(row));
      jobCollection.setTotalRecords(row.getInteger(TOTAL_COUNT_FIELD));
    });
    return jobCollection;
  }

  private JobProfileInfoCollection mapRowToJobProfileInfoCollection(RowSet<Row> rowSet) {
    JobProfileInfoCollection jobCollection = new JobProfileInfoCollection().withTotalRecords(0);
    rowSet.iterator().forEachRemaining(row -> {
      jobCollection.getJobProfilesInfo().add(mapRowToJobProfileInfo(row));
      jobCollection.setTotalRecords(row.getInteger(TOTAL_COUNT_FIELD));
    });
    return jobCollection;
  }

  private JobExecution mapRowToJobExecution(Row row) {
    return new JobExecution()
      .withId(row.getValue(ID_FIELD).toString())
      .withHrId(row.getInteger(HRID_FIELD))
      .withParentJobId(row.getValue(PARENT_ID_FIELD).toString())
      .withSubordinationType(row.get(JobExecution.SubordinationType.class, SUBORDINATION_TYPE_FIELD))
      .withSourcePath(row.getString(SOURCE_PATH_FIELD))
      .withFileName(row.getString(FILE_NAME_FIELD))
      .withStartedDate(Date.from(row.getOffsetDateTime(STARTED_DATE_FIELD).toInstant()))
      .withCompletedDate(mapRowToCompletedDate(row))
      .withStatus(row.get(JobExecution.Status.class, STATUS_FIELD))
      .withUiStatus(row.get(JobExecution.UiStatus.class, UI_STATUS_FIELD))
      .withErrorStatus(row.getString(ERROR_STATUS_FIELD) == null
                       ? null : row.get(JobExecution.ErrorStatus.class, ERROR_STATUS_FIELD))
      .withRunBy(mapRowToRunBy(row))
      .withUserId(row.getValue(USER_ID_FIELD).toString())
      .withProgress(mapRowToStoredProgress(row))
      .withJobProfileInfo(mapRowToJobProfileInfo(row))
      .withJobProfileSnapshotWrapper(mapRowToProfileSnapshotWrapper(row))
      .withJobPartNumber(row.getInteger(JOB_PART_NUMBER))
      .withTotalJobParts(row.getInteger(TOTAL_JOB_PARTS))
      .withTotalRecordsInFile(row.getInteger(TOTAL_RECORDS_IN_FILE));
  }

  private RunBy mapRowToRunBy(Row row) {
    return new RunBy()
      .withFirstName(row.getString(JOB_USER_FIRST_NAME_FIELD))
      .withLastName(row.getString(JOB_USER_LAST_NAME_FIELD));
  }

  private Progress mapRowToStoredProgress(Row row) {
    return new Progress()
      .withJobExecutionId(row.getValue(ID_FIELD).toString())
      .withCurrent(row.getInteger(PROGRESS_CURRENT_FIELD))
      .withTotal(row.getInteger(PROGRESS_TOTAL_FIELD));
  }

  private ProfileSnapshotWrapper mapRowToProfileSnapshotWrapper(Row row) {
    return row.getJsonObject(PROFILE_SNAPSHOT_WRAPPER_FIELD) == null
           ? null : row.getJsonObject(PROFILE_SNAPSHOT_WRAPPER_FIELD).mapTo(ProfileSnapshotWrapper.class);
  }

  private JobExecutionDto mapRowToJobExecutionDto(Row row) {
    return new JobExecutionDto()
      .withId(row.getValue(ID_FIELD).toString())
      .withHrId(row.getInteger(HRID_FIELD))
      .withParentJobId(row.getValue(PARENT_ID_FIELD).toString())
      .withSubordinationType(row.get(JobExecutionDto.SubordinationType.class, SUBORDINATION_TYPE_FIELD))
      .withSourcePath(row.getString(SOURCE_PATH_FIELD))
      .withFileName(row.getString(FILE_NAME_FIELD))
      .withStartedDate(Date.from(row.getOffsetDateTime(STARTED_DATE_FIELD).toInstant()))
      .withCompletedDate(mapRowToCompletedDate(row))
      .withStatus(row.get(JobExecutionDto.Status.class, STATUS_FIELD))
      .withUiStatus(row.get(JobExecutionDto.UiStatus.class, UI_STATUS_FIELD))
      .withErrorStatus(row.getString(ERROR_STATUS_FIELD) == null
                       ? null : row.get(JobExecutionDto.ErrorStatus.class, ERROR_STATUS_FIELD))
      .withRunBy(mapRowToRunBy(row))
      .withUserId(row.getValue(USER_ID_FIELD).toString())
      .withProgress(mapRowToProgress(row))
      .withJobProfileInfo(mapRowToJobProfileInfo(row))
      .withJobPartNumber(row.getInteger(JOB_PART_NUMBER))
      .withTotalJobParts(row.getInteger(TOTAL_JOB_PARTS))
      .withTotalRecordsInFile(row.getInteger(TOTAL_RECORDS_IN_FILE))
      .withCompositeDetails(mapToJobExecutionCompositeDetailsDto(row));
  }

  private Date mapRowToCompletedDate(Row row) {
    return row.getLocalDateTime(COMPLETED_DATE_FIELD) == null
           ? null : Date.from(row.getOffsetDateTime(COMPLETED_DATE_FIELD).toInstant());
  }

  private Progress mapRowToProgress(Row row) {
    if (row.get(JobExecutionDto.SubordinationType.class, SUBORDINATION_TYPE_FIELD)
      .equals(SubordinationType.COMPOSITE_PARENT)) {
      return mapRowToProgressComposite(row);
    }

    Integer processedCount = row.getInteger(CURRENTLY_PROCESSED_FIELD);
    Integer total = row.getInteger(TOTAL_FIELD);
    if (processedCount == null) {
      processedCount = row.getInteger(PROGRESS_CURRENT_FIELD);
    }
    if (total == null) {
      total = row.getInteger(PROGRESS_TOTAL_FIELD);
    }

    return new Progress()
      .withJobExecutionId(row.getValue(ID_FIELD).toString())
      .withCurrent(processedCount)
      .withTotal(total);
  }

  private Progress mapRowToProgressComposite(Row row) {
    JsonArray compositeData = row.getJsonArray(JOB_PROFILE_COMPOSITE_DATA);

    if (Objects.nonNull(compositeData) && !compositeData.isEmpty()) {
      Progress progressDto = new Progress()
        .withJobExecutionId(row.getValue(ID_FIELD).toString());

      int processed = 0;
      int total = 0;

      for (Object o : compositeData) {
        JsonObject jo = (JsonObject) o;

        processed += Optional.ofNullable(jo.getInteger(JOB_PROFILE_COMPOSITE_DATA_CURRENTLY_PROCESSED)).orElse(0);
        total += Optional.ofNullable(jo.getInteger(JOB_PROFILE_COMPOSITE_DATA_TOTAL_RECORDS_COUNT)).orElse(0);
      }

      return progressDto.withCurrent(processed).withTotal(total);
    }

    return null;
  }

  private JobProfileInfo mapRowToJobProfileInfo(Row row) {
    UUID profileId = row.getUUID(JOB_PROFILE_ID_FIELD);
    if (Objects.nonNull(profileId)) {
      return new JobProfileInfo()
        .withId(profileId.toString())
        .withName(row.getString(JOB_PROFILE_NAME_FIELD))
        .withHidden(row.getBoolean(JOB_PROFILE_HIDDEN_FIELD))
        .withDataType(Objects.isNull(row.getString(JOB_PROFILE_DATA_TYPE_FIELD))
                      ? null : JobProfileInfo.DataType.fromValue(row.getString(JOB_PROFILE_DATA_TYPE_FIELD)));
    }
    return null;
  }

  private JobExecutionCompositeDetailsDto mapToJobExecutionCompositeDetailsDto(Row row) {
    if (row.getColumnIndex(JOB_PROFILE_COMPOSITE_DATA) == -1) {
      return null;
    }
    JsonArray compositeData = row.getJsonArray(JOB_PROFILE_COMPOSITE_DATA);
    if (Objects.nonNull(compositeData) && !compositeData.isEmpty()) {
      JobExecutionCompositeDetailsDto detailsDto = new JobExecutionCompositeDetailsDto();

      compositeData.forEach((Object o) -> addChildState(detailsDto, (JsonObject) o));

      return detailsDto;
    }
    return null;
  }

  private void addChildState(JobExecutionCompositeDetailsDto detailsDto, JsonObject jo) {
    JobExecutionDto.Status status = JobExecutionDto.Status.valueOf(jo.getString(JOB_PROFILE_COMPOSITE_DATA_STATUS));

    JobExecutionCompositeDetailDto stateDto = new JobExecutionCompositeDetailDto()
      .withChunksCount(jo.getInteger("cnt"))
      .withTotalRecordsCount(jo.getInteger(JOB_PROFILE_COMPOSITE_DATA_TOTAL_RECORDS_COUNT))
      .withCurrentlyProcessedCount(jo.getInteger(JOB_PROFILE_COMPOSITE_DATA_CURRENTLY_PROCESSED));

    switch (status) {
      case NEW -> detailsDto.setNewState(stateDto);
      case FILE_UPLOADED -> detailsDto.setFileUploadedState(stateDto);
      case PARSING_IN_PROGRESS -> detailsDto.setParsingInProgressState(stateDto);
      case PARSING_FINISHED -> detailsDto.setParsingFinishedState(stateDto);
      case PROCESSING_IN_PROGRESS -> detailsDto.setProcessingInProgressState(stateDto);
      case PROCESSING_FINISHED -> detailsDto.setProcessingFinishedState(stateDto);
      case COMMIT_IN_PROGRESS -> detailsDto.setCommitInProgressState(stateDto);
      case COMMITTED -> detailsDto.setCommittedState(stateDto);
      case ERROR -> detailsDto.setErrorState(stateDto);
      case DISCARDED -> detailsDto.setDiscardedState(stateDto);
      case CANCELLED -> detailsDto.setCancelledState(stateDto);
      default -> throw new IllegalStateException("Invalid child status: " + status);
    }
  }

  private String formatFullTableName(String tenantId, String table) {
    return format("%s.%s", convertToPsqlStandard(tenantId), table);
  }

  private String buildOrderByClause(List<SortField> sortFields) {
    if (CollectionUtils.isEmpty(sortFields)) {
      return EMPTY;
    }
    return sortFields.stream()
      .map(sortField -> CASE_INSENSITIVE_SORTABLE_FIELDS.contains(sortField.field())
                        ? wrapWithLowerCase(sortField)
                        : sortField.toString())
      .map(sortField -> sortField.contains(PROGRESS_TOTAL_FIELD)
                        ? sortField.replace(PROGRESS_TOTAL_FIELD, ORDER_BY_PROGRESS_TOTAL)
                        : sortField)
      .collect(Collectors.joining(", ", "ORDER BY ", EMPTY));
  }

  private String wrapWithLowerCase(SortField sortField) {
    return String.format("lower(%s) %s", sortField.field(), sortField.order());
  }

  private Future<List<String>> mapRowsetValuesToListOfString(RowSet<Row> rowset) {
    List<String> uuidsToBeDeleted = new ArrayList<>();
    rowset.iterator().forEachRemaining(o -> uuidsToBeDeleted.add(String.valueOf(o.getValue(ID))));
    return Future.succeededFuture(uuidsToBeDeleted);
  }

  private Future<RowSet<Row>> fetchJobExecutionIdsConsideredForDeleting(String tenantId, long diffNumberOfDays,
                                                                        Conn connection) {
    String selectForDeletion = format(SELECT_IDS_FOR_DELETION, convertToPsqlStandard(tenantId), TABLE_NAME);
    Tuple queryParams = Tuple.of(LocalDateTime.now().minusDays(diffNumberOfDays).atOffset(ZoneOffset.UTC));
    return connection.execute(selectForDeletion, queryParams);
  }

  private Future<RowSet<Row>> deleteFromRelatedTable(String tableName, UUID[] uuids, Conn connection, String tenantId) {
    String deleteQuery = format(DELETE_FROM_RELATED_TABLE, convertToPsqlStandard(tenantId), tableName);
    Tuple queryParams = Tuple.of(uuids);
    return connection.execute(deleteQuery, queryParams);
  }

  private Future<RowSet<Row>> deleteFromRelatedTableWithDeprecatedNaming(String tableName, UUID[] uuids,
                                                                         Conn connection, String tenantId) {
    String deleteQuery =
      format(DELETE_FROM_RELATED_TABLE_DEPRECATED_NAMING, convertToPsqlStandard(tenantId), tableName);
    Tuple queryParams = Tuple.of(uuids);
    return connection.execute(deleteQuery, queryParams);
  }

  private Future<RowSet<Row>> deleteFromJobExecutionTable(UUID[] uuids, Conn connection, String tenantId) {
    String deleteQuery = format(DELETE_FROM_JOB_EXECUTION_TABLE, convertToPsqlStandard(tenantId), TABLE_NAME);
    Tuple queryParams = Tuple.of(uuids);
    return connection.execute(deleteQuery, queryParams);
  }
}
