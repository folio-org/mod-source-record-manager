package org.folio.services;

import static java.lang.String.format;
import static org.folio.HttpStatus.HTTP_CREATED;
import static org.folio.HttpStatus.HTTP_OK;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_JOB_CANCELLED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.COMMITTED;
import static org.folio.rest.jaxrs.model.JobExecution.Status.NEW;
import static org.folio.rest.jaxrs.model.JobExecution.Status.PARENT;
import static org.folio.rest.jaxrs.model.JobExecution.Status.fromValue;
import static org.folio.rest.jaxrs.model.StatusDto.ErrorStatus.PROFILE_SNAPSHOT_CREATING_ERROR;
import static org.folio.rest.jaxrs.model.StatusDto.Status.CANCELLED;
import static org.folio.rest.jaxrs.model.StatusDto.Status.ERROR;
import static org.folio.verticle.JobExecutionProgressVerticle.COMPLETED_STATUSES;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.handler.HttpException;
import io.vertx.kafka.client.producer.KafkaHeader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.NotFoundException;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.folio.HttpStatus;
import org.folio.dao.JobExecutionDao;
import org.folio.dao.JobExecutionFilter;
import org.folio.dao.util.SortField;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.dataimport.util.RestUtil;
import org.folio.dataimport.util.Try;
import org.folio.kafka.KafkaConfig;
import org.folio.kafka.KafkaHeaderUtils;
import org.folio.rest.client.DataImportProfilesClient;
import org.folio.rest.client.SourceStorageSnapshotsClient;
import org.folio.rest.jaxrs.model.DeleteJobExecutionsResp;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto.SourceType;
import org.folio.rest.jaxrs.model.InitJobExecutionsRsDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecution.SubordinationType;
import org.folio.rest.jaxrs.model.JobExecutionDto;
import org.folio.rest.jaxrs.model.JobExecutionDtoCollection;
import org.folio.rest.jaxrs.model.JobExecutionUserInfoCollection;
import org.folio.rest.jaxrs.model.JobProfile;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.JobProfileInfoCollection;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.Progress;
import org.folio.rest.jaxrs.model.RunBy;
import org.folio.rest.jaxrs.model.Snapshot;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.rest.jaxrs.model.UserInfo;
import org.folio.services.exceptions.JobDuplicateUpdateException;
import org.folio.services.util.EventHandlingUtil;
import org.springframework.stereotype.Service;

/**
 * Implementation of the JobExecutionService, calls JobExecutionDao to access JobExecution metadata.
 *
 * @see JobExecutionService
 * @see JobExecutionDao
 * @see JobExecution
 */
@Log4j2
@Service
public class JobExecutionServiceImpl implements JobExecutionService {

  private static final String GET_USER_URL = "/users?query=id==";
  private static final String DEFAULT_LASTNAME = "SYSTEM";
  private static final String NO_FILE_NAME = "No file name";

  private static final List<JobExecution.UiStatus> COMPLETE_STATUSES = Collections.unmodifiableList(Arrays.asList(
    JobExecution.UiStatus.CANCELLED,
    JobExecution.UiStatus.DISCARDED,
    JobExecution.UiStatus.ERROR,
    JobExecution.UiStatus.RUNNING_COMPLETE
  ));

  private final JobExecutionDao jobExecutionDao;
  private final KafkaConfig kafkaConfig;

  public JobExecutionServiceImpl(JobExecutionDao jobExecutionDao, KafkaConfig kafkaConfig) {
    this.jobExecutionDao = jobExecutionDao;
    this.kafkaConfig = kafkaConfig;
  }

  @Override
  public Future<JobExecutionDtoCollection> getJobExecutionsWithoutParentMultiple(JobExecutionFilter filter,
                                                                                 List<SortField> sortFields, int offset,
                                                                                 int limit, String tenantId) {
    return jobExecutionDao.getJobExecutionsWithoutParentMultiple(filter, sortFields, offset, limit, tenantId);
  }

  @Override
  public Future<InitJobExecutionsRsDto> initializeJobExecutions(InitJobExecutionsRqDto jobExecutionsRqDto,
                                                                ConnectionParams params) {
    log.debug("initializeJobExecutions:: userId {}", jobExecutionsRqDto.getUserId());
    if (jobExecutionsRqDto.getSourceType().equals(InitJobExecutionsRqDto.SourceType.FILES)
        && jobExecutionsRqDto.getFiles().isEmpty()) {
      String errorMessage = "Received files must not be empty";
      log.warn(errorMessage);
      return Future.failedFuture(new BadRequestException(errorMessage));
    } else {
      String parentJobId = jobExecutionsRqDto.getParentJobId();
      String parentJobExecutionId = StringUtils.isNotBlank(parentJobId) ? parentJobId : UUID.randomUUID().toString();
      return lookupUser(jobExecutionsRqDto.getUserId(), params)
        .compose(userInfo -> {
          List<JobExecution> jobExecutions =
            prepareJobExecutionList(parentJobExecutionId, jobExecutionsRqDto.getFiles(), userInfo, jobExecutionsRqDto);
          List<Snapshot> snapshots = prepareSnapshotList(jobExecutions);
          Future<List<String>> savedJsonExecutionsFuture = saveJobExecutions(jobExecutions, params.getTenantId());
          Future<List<String>> savedSnapshotsFuture = saveSnapshots(snapshots, params);
          return Future.all(Arrays.asList(savedJsonExecutionsFuture, savedSnapshotsFuture))
            .map(new InitJobExecutionsRsDto()
              .withParentJobExecutionId(parentJobExecutionId)
              .withJobExecutions(jobExecutions));
        });
    }
  }

  public Future<JobExecution> updateJobExecutionWithSnapshotStatus(JobExecution jobExecution, ConnectionParams params) {
    return updateJobExecution(jobExecution, params)
      .compose(jobExec -> updateSnapshotStatus(jobExecution, params));
  }

  @Override
  public Future<JobExecution> updateJobExecutionWithSnapshotStatusAsync(JobExecution jobExecution,
                                                                        ConnectionParams params) {
    log.debug("updateJobExecutionWithSnapshotStatusAsync:: jobExecutionId={}", jobExecution.getId());

    Function<JobExecution, Future<JobExecution>> updateChain = execToUpdate ->
      updateJobExecution(execToUpdate, params)
        .compose(updatedExec -> updateSnapshotStatus(updatedExec, params))
        .onSuccess(
          updatedExec -> log.info("Successfully updated snapshot status for jobExecutionId={}", jobExecution.getId()));

    if (jobExecution.getSubordinationType() == JobExecution.SubordinationType.COMPOSITE_PARENT) {
      log.debug("updateJobExecutionWithSnapshotStatusAsync:: Handle parent job with jobExecutionId={}",
        jobExecution.getId());
      return updateParentJobIfNotCompleted(jobExecution, params, updateChain);
    } else {
      return updateChain.apply(jobExecution);
    }
  }

  @Override
  public Future<JobExecution> updateJobExecution(JobExecution jobExecution, ConnectionParams params) {
    log.debug("updateJobExecution:: jobExecutionId={}", jobExecution.getId());
    return jobExecutionDao.updateBlocking(jobExecution.getId(), currentJobExec -> {
      Promise<JobExecution> promise = Promise.promise();
      if (PARENT.equals(jobExecution.getStatus()) ^ PARENT.equals(
        currentJobExec.getStatus())) {
        String errorMessage = format("JobExecution %s current status is %s and cannot be updated to %s",
          currentJobExec.getId(), currentJobExec.getStatus(), jobExecution.getStatus());
        log.warn(errorMessage);
        promise.fail(new BadRequestException(errorMessage));
      } else {
        currentJobExec = jobExecution;
        promise.complete(currentJobExec);
      }
      return promise.future();
    }, params.getTenantId());
  }

  @Override
  public Future<Optional<JobExecution>> getJobExecutionById(String id, String tenantId) {
    return jobExecutionDao.getJobExecutionById(id, tenantId);
  }

  @Override
  public Future<JobExecutionDtoCollection> getJobExecutionCollectionByParentId(String parentId, int offset, int limit,
                                                                               String tenantId) {
    return jobExecutionDao.getJobExecutionById(parentId, tenantId)
      .compose(optionalJobExecution -> optionalJobExecution
        .map((JobExecution jobExec) -> {
          SubordinationType subordinationType = jobExec.getSubordinationType();
          if (JobExecution.SubordinationType.PARENT_MULTIPLE == subordinationType
              || JobExecution.SubordinationType.COMPOSITE_PARENT == subordinationType) {
            return jobExecutionDao.getChildrenJobExecutionsByParentId(jobExec.getId(), offset, limit, tenantId);
          } else {
            return Future.succeededFuture(new JobExecutionDtoCollection().withTotalRecords(0));
          }
        })
        .orElse(Future.failedFuture(new NotFoundException(
          format("JobExecution with id '%s' was not found", parentId))))
      );
  }

  @Override
  public Future<JobExecution> updateJobExecutionStatus(String jobExecutionId, StatusDto status,
                                                       ConnectionParams params) {
    log.debug("updateJobExecutionStatus:: jobExecutionId={}, status {}", jobExecutionId, status.getStatus());
    if (PARENT.name().equals(status.getStatus().name())) {
      String errorMessage = "Cannot update JobExecution status to PARENT";
      log.warn(errorMessage);
      return Future.failedFuture(new BadRequestException(errorMessage));
    }
    return jobExecutionDao
      .updateBlocking(jobExecutionId, jobExecution -> applyStatus(jobExecution, status, jobExecutionId),
        params.getTenantId())
      .compose(jobExecution -> updateSnapshotStatus(jobExecution, params))
      .compose(jobExecution -> completeCompositeParentIfNeeded(jobExecution, params));
  }

  @Override
  public Future<JobExecution> setJobProfileToJobExecution(String jobExecutionId, JobProfileInfo jobProfile,
                                                          ConnectionParams params) {
    log.debug("setJobProfileToJobExecution:: jobExecutionId={}, jobProfileId {}", jobExecutionId, jobProfile.getId());
    return loadJobProfileById(jobProfile.getId(), params)
      .map(profile -> jobProfile.withName(profile.getName()))
      .compose(v -> jobExecutionDao
        .updateBlocking(jobExecutionId, jobExecution -> {
          if (jobExecution.getJobProfileSnapshotWrapper() != null) {
            throw new BadRequestException(
              String.format("JobExecution already associated to JobProfile with id '%s'", jobProfile.getId()));
          }
          return createJobProfileSnapshotWrapper(jobProfile, params)
            .map(profileSnapshotWrapper -> jobExecution
              .withJobProfileInfo(jobProfile)
              .withJobProfileSnapshotWrapper(profileSnapshotWrapper));
        }, params.getTenantId())
        .recover(throwable -> {
          StatusDto statusDto = new StatusDto().withStatus(ERROR).withErrorStatus(PROFILE_SNAPSHOT_CREATING_ERROR);
          return updateJobExecutionStatus(jobExecutionId, statusDto, params)
            .compose(ar -> Future.failedFuture(throwable));
        }));
  }

  @Override
  public Future<Boolean> completeJobExecutionWithCancelledStatus(String jobExecutionId, ConnectionParams params) {
    return jobExecutionDao.getJobExecutionById(jobExecutionId, params.getTenantId())
      .map(optionalJobExecution -> optionalJobExecution
        .orElseThrow(() -> new NotFoundException(format("JobExecution with id '%s' was not found", jobExecutionId))))
      .map(this::verifyJobExecution)
      .map(this::modifyJobExecutionToCompleteWithCancelledStatus)
      .compose(jobExec -> updateJobExecutionWithCancelledStatus(jobExec, params))
      .map(true)
      .recover(throwable -> throwable instanceof JobDuplicateUpdateException
                            ? Future.succeededFuture(true)
                            : Future.failedFuture(throwable))
      .onSuccess(v -> log.info("completeJobExecutionWithCancelledStatus:: Job execution was cancelled "
                               + "successfully, jobExecutionId: '{}'", jobExecutionId))
      .onFailure(e -> log.warn("completeJobExecutionWithCancelledStatus:: Failed to complete job "
                               + "execution with CANCELLED status, jobExecutionId: '{}'", jobExecutionId, e));
  }

  @Override
  public Future<DeleteJobExecutionsResp> softDeleteJobExecutionsByIds(List<String> ids, String tenantId) {
    return jobExecutionDao.softDeleteJobExecutionsByIds(ids, tenantId);
  }

  @Override
  public Future<JobProfileInfoCollection> getRelatedJobProfiles(int offset, int limit, String tenantId) {
    return jobExecutionDao.getRelatedJobProfiles(offset, limit, tenantId);
  }

  @Override
  public Future<JobExecutionUserInfoCollection> getRelatedUsersInfo(int offset, int limit, String tenantId) {
    return jobExecutionDao.getRelatedUsersInfo(offset, limit, tenantId);
  }

  protected Future<JobExecution> updateSnapshotStatus(JobExecution jobExecution, ConnectionParams params) {
    log.debug("updateSnapshotStatus:: jobExecutionId={}", jobExecution.getId());
    Promise<JobExecution> promise = Promise.promise();
    Snapshot snapshot = new Snapshot()
      .withJobExecutionId(jobExecution.getId())
      .withStatus(Snapshot.Status.fromValue(jobExecution.getStatus().name()));

    try {
      new SourceStorageSnapshotsClient(params.getConnectionUrl(), params.getTenantId(), params.getToken())
        .putSourceStorageSnapshotsByJobExecutionId(jobExecution.getId(), snapshot, response -> {
          if (response.result().statusCode() == HttpStatus.HTTP_OK.toInt()) {
            promise.complete(jobExecution);
          } else {
            log.warn("Update snapshot status failed for jobExecution with id {}. Response code={}",
              jobExecution.getId(), response.result().statusCode());
            log.warn("Response: {}", response.result().bodyAsString());
            markSnapshotUpdateError(jobExecution, params, promise);
          }
        });
    } catch (Exception e) {
      log.warn("updateSnapshotStatus:: Error during update for Snapshot with id {}", jobExecution.getId(), e);
      promise.fail(e);
    }
    return promise.future();
  }

  private Future<JobExecution> updateParentJobIfNotCompleted(
    JobExecution jobExecution, ConnectionParams params, Function<JobExecution, Future<JobExecution>> updateChain) {
    return getJobExecutionById(jobExecution.getId(), params.getTenantId())
      .compose(parentJobOptional -> {
        if (parentJobOptional.isEmpty()) {
          return Future.failedFuture(new NotFoundException(
            format("updateJobExecutionWithSnapshotStatusAsync:: Couldn't find parent job with jobExecutionId=%s",
              jobExecution.getId())));
        }

        JobExecution parentJobInDb = parentJobOptional.get();
        if (COMPLETED_STATUSES.contains(parentJobInDb.getUiStatus())) {
          String errorMessage = String.format("updateJobExecutionWithSnapshotStatusAsync:: "
                                              + "Parent job with jobExecutionId=%s already has completed status. "
                                              + "Skipping update.", parentJobInDb.getId());
          log.warn(errorMessage);
          return Future.failedFuture(new BadRequestException(errorMessage));
        } else {
          return updateChain.apply(jobExecution);
        }
      });
  }

  private Future<JobExecution> applyStatus(JobExecution jobExecution, StatusDto status, String jobExecutionId) {
    Promise<JobExecution> promise = Promise.promise();
    try {
      if (PARENT.name().equals(jobExecution.getStatus().name())) {
        String message = format("JobExecution %s current status is PARENT and cannot be updated", jobExecutionId);
        log.warn(message);
        promise.fail(new BadRequestException(message));
      } else {
        jobExecution.setStatus(fromValue(status.getStatus().name()));
        jobExecution.setUiStatus(
          JobExecution.UiStatus.fromValue(Status.valueOf(status.getStatus().name()).getUiStatus()));
        updateJobExecutionIfErrorExist(status, jobExecution);
        promise.complete(jobExecution);
      }
    } catch (Exception e) {
      String errorMessage = "Error updating JobExecution with jobExecutionId=" + jobExecutionId;
      log.warn(errorMessage, e);
      promise.fail(errorMessage);
    }
    return promise.future();
  }

  /**
   * If a composite child has finished and all other children are finished too,
   * marks the composite parent as completed.
   */
  private Future<JobExecution> completeCompositeParentIfNeeded(JobExecution jobExecution, ConnectionParams params) {
    if (jobExecution.getSubordinationType().equals(SubordinationType.COMPOSITE_CHILD)
        && COMPLETE_STATUSES.contains(jobExecution.getUiStatus())) {
      return this.getJobExecutionById(jobExecution.getParentJobId(), params.getTenantId())
        .map(v -> v.orElseThrow(() -> new IllegalStateException("Could not find parent job execution")))
        .compose(parentExecution -> completeIfAllChildrenCompleted(parentExecution, params));
    }
    return Future.succeededFuture(jobExecution);
  }

  private Future<JobExecution> completeIfAllChildrenCompleted(JobExecution parentExecution, ConnectionParams params) {
    return this.getJobExecutionCollectionByParentId(parentExecution.getId(), 0, Integer.MAX_VALUE,
        params.getTenantId())
      .map(JobExecutionDtoCollection::getJobExecutions)
      // ensure all other children are completed
      .map(children ->
        children.stream()
          .filter(child -> child.getSubordinationType().equals(JobExecutionDto.SubordinationType.COMPOSITE_CHILD))
          .map(JobExecutionDto::getUiStatus)
          .map(JobExecutionDto.UiStatus::toString)
          .map(JobExecution.UiStatus::fromValue)
          .allMatch(COMPLETE_STATUSES::contains)
      )
      .compose(allChildrenCompleted -> {
        if (Boolean.TRUE.equals(allChildrenCompleted)) {
          log.info("All children for job {} have completed!", parentExecution.getId());
          parentExecution.withStatus(COMMITTED)
            .withUiStatus(JobExecution.UiStatus.RUNNING_COMPLETE)
            .withCompletedDate(new Date());
          return this.updateJobExecutionWithSnapshotStatus(parentExecution, params);
        }
        return Future.succeededFuture(parentExecution);
      });
  }

  private void markSnapshotUpdateError(JobExecution jobExecution, ConnectionParams params,
                                       Promise<JobExecution> promise) {
    jobExecutionDao.updateBlocking(jobExecution.getId(), jobExec -> {
      jobExec.setErrorStatus(JobExecution.ErrorStatus.SNAPSHOT_UPDATE_ERROR);
      jobExec.setStatus(JobExecution.Status.ERROR);
      jobExec.setUiStatus(JobExecution.UiStatus.ERROR);
      jobExec.setCompletedDate(new Date());
      Promise<JobExecution> jobExecutionPromise = Promise.promise();
      jobExecutionPromise.complete(jobExec);
      return jobExecutionPromise.future();
    }, params.getTenantId()).onComplete(jobExecutionUpdate -> {
      String message = "Couldn't update snapshot status for jobExecution with id " + jobExecution.getId();
      log.warn(message);
      promise.fail(message);
    });
  }

  private Future<ProfileSnapshotWrapper> createJobProfileSnapshotWrapper(JobProfileInfo jobProfile,
                                                                         ConnectionParams params) {
    log.debug("createJobProfileSnapshotWrapper:: jobProfileId {}", jobProfile.getId());
    Promise<ProfileSnapshotWrapper> promise = Promise.promise();

    new DataImportProfilesClient(params.getConnectionUrl(), params.getTenantId(), params.getToken())
      .postDataImportProfilesJobProfileSnapshotsById(jobProfile.getId(), response -> {
        if (response.result().statusCode() == HTTP_CREATED.toInt()) {
          promise.handle(Try.itGet(() -> response.result().bodyAsJsonObject().mapTo(ProfileSnapshotWrapper.class)));
        } else {
          String message =
            String.format("Error creating ProfileSnapshotWrapper by JobProfile id '%s', response code %s",
              jobProfile.getId(), response.result().statusCode());
          log.warn(message);
          promise.fail(message);
        }
      });
    return promise.future();
  }

  private Future<JobProfile> loadJobProfileById(String jobProfileId, ConnectionParams params) {
    log.debug("loadJobProfileById:: jobProfileId {}", jobProfileId);
    Promise<JobProfile> promise = Promise.promise();
    new DataImportProfilesClient(params.getConnectionUrl(), params.getTenantId(), params.getToken())
      .getDataImportProfilesJobProfilesById(jobProfileId, false, response -> {
        if (response.result().statusCode() == HTTP_OK.toInt()) {
          promise.handle(Try.itGet(() -> response.result().bodyAsJsonObject().mapTo(JobProfile.class)));
        } else {
          String message =
            String.format("Error loading JobProfile by JobProfile id '%s', response code %s", jobProfileId,
              response.result().statusCode());
          log.warn(message);
          promise.fail(message);
        }
      });

    return promise.future();
  }

  private Future<Void> updateJobExecutionWithCancelledStatus(JobExecution jobExecution, ConnectionParams params) {
    log.debug("updateJobExecutionWithCancelledStatus:: Trying to update job execution with CANCELLED status, "
              + "jobExecutionId: '{}'", jobExecution.getId());
    return jobExecutionDao.updateJobExecution(jobExecution, params.getTenantId())
      .compose(updatedJob -> Future.all(
        sendDiJobCancelledEvent(jobExecution, params),
        updateSnapshotStatus(jobExecution, params)
      ))
      .mapEmpty();
  }

  private Future<Void> sendDiJobCancelledEvent(JobExecution jobExecution, ConnectionParams params) {
    List<KafkaHeader> kafkaHeaders = new ArrayList<>(KafkaHeaderUtils.kafkaHeadersFromMap(params.getHeaders()));
    kafkaHeaders.add(KafkaHeader.header(DataImportHeaders.JOB_EXECUTION_ID, jobExecution.getId()));
    return EventHandlingUtil.sendEventToKafka(params.getTenantId(), jobExecution.getId(), DI_JOB_CANCELLED.value(),
        kafkaHeaders, kafkaConfig, jobExecution.getId())
      .mapEmpty();
  }

  /**
   * Creates and returns list of JobExecution entities depending on received files.
   * In a case if only one file passed, method returns list with one JobExecution entity
   * signed by SINGLE_PARENT status.
   * In a case if N files passed (N > 1), method returns list with JobExecution entities
   * with one JobExecution entity signed by PARENT_MULTIPLE and N JobExecution entities signed by CHILD status.
   *
   * @param parentJobExecutionId id of the parent JobExecution entity
   * @param files                Representations of the Files user uploads
   * @param userInfo             The user creating JobExecution
   * @param dto                  {@link InitJobExecutionsRqDto}
   * @return list of JobExecution entities
   */
  private List<JobExecution> prepareJobExecutionList(String parentJobExecutionId, List<File> files, UserInfo userInfo,
                                                     InitJobExecutionsRqDto dto) {
    String userId = dto.getUserId();
    SourceType sourceType = dto.getSourceType();
    RunBy runBy = buildRunByFromUserInfo(userInfo);
    switch (sourceType) {
      case ONLINE -> {
        JobProfileInfo jobProfileInfo = dto.getJobProfileInfo();
        return Collections.singletonList(
          buildNewJobExecution(true, true, false, parentJobExecutionId, NO_FILE_NAME, userId)
            .withJobProfileInfo(jobProfileInfo)
            .withRunBy(runBy));
      }

      case COMPOSITE -> {
        return Collections.singletonList(buildCompositeJobExecution(parentJobExecutionId, files, runBy, dto));
      }

      case FILES -> {
        return buildFileJobExecutions(parentJobExecutionId, files, runBy, userId);
      }
      default -> throw new IllegalArgumentException("InitJobExecutionsRqDto.getSourceType() can not be null");
    }
  }

  private JobExecution buildCompositeJobExecution(String parentJobExecutionId, List<File> files, RunBy runBy,
                                                  InitJobExecutionsRqDto dto) {
    var parentJobId = dto.getParentJobId();
    var isParent = StringUtils.isBlank(parentJobId);
    File file = files.getFirst();
    return buildNewJobExecution(isParent, true, true, parentJobExecutionId, file.getName(), dto.getUserId())
      .withJobPartNumber(dto.getJobPartNumber())
      .withTotalJobParts(dto.getTotalJobParts())
      .withRunBy(runBy);
  }

  private List<JobExecution> buildFileJobExecutions(String parentJobExecutionId, List<File> files, RunBy runBy,
                                                    String userId) {
    List<JobExecution> result = new ArrayList<>();
    if (files.size() > 1) {
      for (File file : files) {
        result.add(buildNewJobExecution(false, false, false, parentJobExecutionId, file.getName(), userId)
          .withRunBy(runBy));
      }
      result.add(buildNewJobExecution(true, false, false, parentJobExecutionId, null, userId)
        .withRunBy(runBy));
    } else {
      File file = files.getFirst();
      result.add(buildNewJobExecution(true, true, false, parentJobExecutionId, file.getName(), userId)
        .withRunBy(runBy));
    }
    return result;
  }

  private RunBy buildRunByFromUserInfo(UserInfo info) {
    RunBy result = new RunBy();
    if (info != null) {
      result.setFirstName(info.getFirstName());
      result.setLastName(info.getLastName());
    }
    return result;
  }

  /**
   * Finds user by user id and returns UserInfo.
   *
   * @param userId user id
   * @param params Okapi connection params
   * @return Future with found UserInfo
   */
  private Future<UserInfo> lookupUser(String userId, ConnectionParams params) {
    Promise<UserInfo> promise = Promise.promise();
    RestUtil.doRequest(params, GET_USER_URL + userId, HttpMethod.GET, null)
      .onComplete(getUserResult -> {
        if (RestUtil.validateAsyncResult(getUserResult, promise)) {
          completeWithUserInfo(getUserResult.result().getJson(), userId, promise);
        }
      });
    return promise.future();
  }

  private void completeWithUserInfo(JsonObject response, String userId, Promise<UserInfo> promise) {
    if (!response.containsKey("totalRecords") || !response.containsKey("users")) {
      promise.fail("Error, missing field(s) 'totalRecords' and/or 'users' in user response object");
      return;
    }
    int recordCount = response.getInteger("totalRecords");
    if (recordCount > 1) {
      String errorMessage = "There are more then one user by requested user id : " + userId;
      log.warn(errorMessage);
      promise.fail(errorMessage);
    } else if (recordCount == 0) {
      String errorMessage = "No user found by user id :" + userId;
      log.warn(errorMessage);
      promise.fail(errorMessage);
    } else {
      promise.complete(buildUserInfo(response.getJsonArray("users").getJsonObject(0)));
    }
  }

  private UserInfo buildUserInfo(JsonObject jsonUser) {
    JsonObject userPersonalInfo = jsonUser.getJsonObject("personal");
    String userName = jsonUser.getString("username");
    return new UserInfo()
      .withFirstName(Objects.isNull(userPersonalInfo)
                     ? userName : userPersonalInfo.getString("firstName"))
      .withLastName(Objects.isNull(userPersonalInfo)
                    ? DEFAULT_LASTNAME : userPersonalInfo.getString("lastName"))
      .withUserName(userName);
  }

  /**
   * Create new JobExecution object and fill fields.
   */
  private JobExecution buildNewJobExecution(boolean isParent, boolean isSingle, boolean isComposite,
                                            String parentJobExecutionId, String fileName, String userId) {
    log.debug("buildNewJobExecution:: parentJobExecutionId={}, fileName {}, userId {}",
      parentJobExecutionId, fileName, userId);
    JobExecution job = new JobExecution()
      .withId(isParent ? parentJobExecutionId : UUID.randomUUID().toString())
      .withParentJobId(parentJobExecutionId)
      .withSourcePath(fileName)
      .withFileName(FilenameUtils.getName(fileName))
      .withProgress(new Progress()
        .withCurrent(0)
        .withTotal(100))
      .withUserId(userId)
      .withStartedDate(new Date());
    if (!isParent) {
      job.withSubordinationType(
          isComposite ? JobExecution.SubordinationType.COMPOSITE_CHILD : JobExecution.SubordinationType.CHILD)
        .withStatus(NEW)
        .withUiStatus(JobExecution.UiStatus.valueOf(Status.valueOf(NEW.value()).getUiStatus()));
    } else {
      initParentState(job, isSingle, isComposite);
    }
    return job;
  }

  private void initParentState(JobExecution job, boolean isSingle, boolean isComposite) {
    if (isComposite) {
      job.setSubordinationType(JobExecution.SubordinationType.COMPOSITE_PARENT);
    } else if (isSingle) {
      job.setSubordinationType(JobExecution.SubordinationType.PARENT_SINGLE);
    } else {
      job.setSubordinationType(JobExecution.SubordinationType.PARENT_MULTIPLE);
    }

    if (isSingle) {
      job.setStatus(NEW);
      job.setUiStatus(JobExecution.UiStatus.valueOf(Status.valueOf(NEW.value()).getUiStatus()));
    } else {
      job.setStatus(PARENT);
      job.setUiStatus(
        JobExecution.UiStatus.valueOf(Status.valueOf(PARENT.value()).getUiStatus()));
    }
  }

  /**
   * Creates and returns list of Snapshot entities depending on received JobExecution entities.
   * For each JobExecution signed by SINGLE_PARENT or CHILD status
   * method creates Snapshot entity.
   *
   * @param jobExecutions list of JobExecution entities
   * @return returns list of Snapshot entities
   */
  private List<Snapshot> prepareSnapshotList(List<JobExecution> jobExecutions) {
    List<Snapshot> snapshotList = new ArrayList<>();
    for (JobExecution jobExecution : jobExecutions) {
      if (!JobExecution.SubordinationType.PARENT_MULTIPLE.equals(jobExecution.getSubordinationType())) {
        snapshotList.add(new Snapshot().withJobExecutionId(jobExecution.getId())
          .withStatus(Snapshot.Status.NEW));
      }
    }
    return snapshotList;
  }

  /**
   * Performs save for received JobExecution entities using {@link JobExecutionDao}.
   *
   * @param jobExecutions list on JobExecution entities
   * @return future
   */
  private Future<List<String>> saveJobExecutions(List<JobExecution> jobExecutions, String tenantId) {
    log.debug("saveJobExecutions:: jobExecutionIds {}, tenantId {}",
      jobExecutions.stream().map(JobExecution::getId).toList(), tenantId);
    List<Future<String>> savedJobExecutionFutures = new ArrayList<>();
    for (JobExecution jobExecution : jobExecutions) {
      Future<String> savedJobExecutionFuture = jobExecutionDao.save(jobExecution, tenantId);
      savedJobExecutionFutures.add(savedJobExecutionFuture);
    }
    return Future.all(savedJobExecutionFutures).map(compositeFuture -> compositeFuture.result().list());
  }

  /**
   * Performs save for received Snapshot entities.
   * For each Snapshot posts the request to mod-source-record-manager.
   *
   * @param snapshots list of Snapshot entities
   * @param params    object-wrapper with params necessary to connect to OKAPI
   * @return future
   */
  private Future<List<String>> saveSnapshots(List<Snapshot> snapshots, ConnectionParams params) {
    List<Future<String>> postedSnapshotFutures = new ArrayList<>();
    for (Snapshot snapshot : snapshots) {
      Future<String> postedSnapshotFuture = postSnapshot(snapshot, params);
      postedSnapshotFutures.add(postedSnapshotFuture);
    }
    return Future.all(postedSnapshotFutures).map(compositeFuture -> compositeFuture.result().list());
  }

  /**
   * Performs post request with given Snapshot entity.
   *
   * @param snapshot Snapshot entity
   * @param params   object-wrapper with params necessary to connect to OKAPI
   * @return future
   */
  private Future<String> postSnapshot(Snapshot snapshot, ConnectionParams params) {
    log.debug("postSnapshot:: jobExecutionId={}", snapshot.getJobExecutionId());

    try {
      return new SourceStorageSnapshotsClient(params.getConnectionUrl(), params.getTenantId(), params.getToken())
        .postSourceStorageSnapshots(snapshot)
        .onFailure(e -> log.warn("postSnapshot:: Error during post for new Snapshot, jobExecutionId: {}",
          snapshot.getJobExecutionId(), e))
        .compose(response -> {
          if (response.statusCode() != HttpStatus.HTTP_CREATED.toInt()) {
            log.warn(
              "postSnapshot:: Error during post for new Snapshot, jobExecutionId: {}. Status code: {}, body: '{}'",
              snapshot.getJobExecutionId(), response.statusCode(), response.bodyAsString());
            return Future.failedFuture(new HttpException(response.statusCode(), "Error during post for new Snapshot."));
          } else {
            return Future.succeededFuture(response.bodyAsString());
          }
        });
    } catch (Exception e) {
      log.warn("postSnapshot:: Error during post for new Snapshot, jobExecutionId: {}",
        snapshot.getJobExecutionId(), e);
      return Future.failedFuture(e);
    }
  }

  private JobExecution verifyJobExecution(JobExecution jobExecution) {
    if (jobExecution.getStatus() == JobExecution.Status.ERROR
        || jobExecution.getStatus() == JobExecution.Status.COMMITTED
        || jobExecution.getStatus() == JobExecution.Status.CANCELLED) {
      String msg =
        String.format("JobExecution with status '%s' cannot be forcibly completed", jobExecution.getStatus());
      log.info(msg);
      throw new JobDuplicateUpdateException(msg);
    }
    return jobExecution;
  }

  private JobExecution modifyJobExecutionToCompleteWithCancelledStatus(JobExecution jobExecution) {
    return jobExecution
      .withStatus(JobExecution.Status.CANCELLED)
      .withUiStatus(JobExecution.UiStatus.CANCELLED)
      .withCompletedDate(new Date());
  }

  /**
   * Updates jobExecution object, if Error exists.
   *
   * @param status       - DTO which contains new status
   * @param jobExecution - specific JobExecution
   */
  private void updateJobExecutionIfErrorExist(StatusDto status, JobExecution jobExecution) {
    if (status.getStatus() == ERROR) {
      jobExecution.setErrorStatus(JobExecution.ErrorStatus.fromValue(status.getErrorStatus().name()));
      jobExecution.setCompletedDate(new Date());
      if (jobExecution.getErrorStatus().equals(JobExecution.ErrorStatus.FILE_PROCESSING_ERROR)) {
        jobExecution.setProgress(jobExecution.getProgress().withTotal(0));
      }
    } else if (status.getStatus() == CANCELLED) {
      jobExecution.setCompletedDate(new Date());
    }
  }
}
