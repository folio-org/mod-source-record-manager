package org.folio.services;

import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MAPPING_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MATCH_PROFILE;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.pgclient.PgException;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import javax.ws.rs.NotFoundException;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.collections4.CollectionUtils;
import org.folio.MappingProfile;
import org.folio.MatchDetail;
import org.folio.MatchProfile;
import org.folio.dao.JobExecutionSourceChunkDao;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionSourceChunk;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.ProfileType;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.services.exceptions.UnsupportedProfileException;

@Log4j2
public abstract class AbstractChunkProcessingService implements ChunkProcessingService {

  public static final String UNIQUE_CONSTRAINT_VIOLATION_CODE = "23505";
  private static final String JOB_EXECUTION_MARKED_AS_ERROR_MSG =
    "Couldn't update JobExecution status, JobExecution already marked as ERROR";
  private static final String JOB_EXECUTION_MARKED_AS_CANCELLED_MSG =
    "Couldn't update JobExecution status, JobExecution already marked as CANCELLED";
  protected JobExecutionSourceChunkDao jobExecutionSourceChunkDao;
  protected JobExecutionService jobExecutionService;

  protected AbstractChunkProcessingService(JobExecutionSourceChunkDao jobExecutionSourceChunkDao,
                                           JobExecutionService jobExecutionService) {
    this.jobExecutionSourceChunkDao = jobExecutionSourceChunkDao;
    this.jobExecutionService = jobExecutionService;
  }

  @Override
  public Future<Boolean> processChunk(RawRecordsDto incomingChunk, String jobExecutionId, boolean acceptInstanceId,
                                      ConnectionParams params) {
    log.debug("AbstractChunkProcessingService:: processChunk for jobExecutionId: {}", jobExecutionId);
    prepareChunk(incomingChunk);
    return jobExecutionService.getJobExecutionById(jobExecutionId, params.getTenantId())
      .compose(optionalJobExecution -> optionalJobExecution
        .map(jobExecution -> mapJobExecution(incomingChunk, jobExecution, acceptInstanceId, params))
        .orElse(Future.failedFuture(
          new NotFoundException(String.format("Couldn't find JobExecution with id %s", jobExecutionId)))));
  }

  @Override
  public Future<Boolean> processChunk(RawRecordsDto incomingChunk, JobExecution jobExecution, ConnectionParams params) {
    log.debug("AbstractChunkProcessingService:: processChunk with jobExecutionId: {}", jobExecution.getId());
    prepareChunk(incomingChunk);
    return mapJobExecution(incomingChunk, jobExecution, false, params);
  }

  /**
   * Process chunk of RawRecords.
   *
   * @param incomingChunk  - chunk with raw records
   * @param sourceChunk    - source chunk job execution
   * @param jobExecutionId - JobExecution id
   * @param params         - okapi connection params
   * @return future with boolean
   */
  protected abstract Future<Boolean> processRawRecordsChunk(RawRecordsDto incomingChunk,
                                                            JobExecutionSourceChunk sourceChunk,
                                                            String jobExecutionId, boolean acceptInstanceId,
                                                            ConnectionParams params);

  /**
   * Checks JobExecution current status and updates it if needed.
   *
   * @param jobExecutionId - JobExecution id
   * @param status         - required statusDto of JobExecution
   * @param params         - okapi connection params
   * @return future
   */
  protected Future<JobExecution> checkAndUpdateJobExecutionStatusIfNecessary(String jobExecutionId, StatusDto status,
                                                                             ConnectionParams params) {
    return jobExecutionService.getJobExecutionById(jobExecutionId, params.getTenantId())
      .compose(optionalJobExecution -> optionalJobExecution
        .map(jobExecution -> {
          log.debug("Checking JobExecution status for jobExecutionId: {}, current status: {}, required status: {}",
            jobExecutionId, jobExecution.getStatus(), status.getStatus());

          if (jobExecution.getStatus() == JobExecution.Status.ERROR) {
            log.warn(JOB_EXECUTION_MARKED_AS_ERROR_MSG);
            return Future.<JobExecution>failedFuture(JOB_EXECUTION_MARKED_AS_ERROR_MSG);
          }
          if (jobExecution.getStatus() == JobExecution.Status.CANCELLED) {
            log.warn(JOB_EXECUTION_MARKED_AS_CANCELLED_MSG);
            return Future.<JobExecution>failedFuture(JOB_EXECUTION_MARKED_AS_CANCELLED_MSG);
          }
          if (jobExecution.getStatus() == JobExecution.Status.COMMITTED) {
            return Future.succeededFuture(jobExecution);
          }
          if (!status.getStatus().value().equals(jobExecution.getStatus().value())) {
            return jobExecutionService.updateJobExecutionStatus(jobExecutionId, status, params);
          }
          return Future.succeededFuture(jobExecution);
        }).orElse(Future.failedFuture(
          new NotFoundException(String.format("Couldn't find JobExecution with id %s", jobExecutionId)))));
  }

  private Future<Boolean> mapJobExecution(RawRecordsDto incomingChunk, JobExecution jobExecution,
                                          boolean acceptInstanceId, ConnectionParams params) {
    if (isNotSupportedJobProfileExists(jobExecution)) {
      return Future.failedFuture(new UnsupportedProfileException("Unsupported type of Job Profile."));
    }

    JobExecutionSourceChunk sourceChunk = new JobExecutionSourceChunk()
      .withId(incomingChunk.getId())
      .withJobExecutionId(jobExecution.getId())
      .withLast(incomingChunk.getRecordsMetadata().getLast())
      .withState(JobExecutionSourceChunk.State.IN_PROGRESS)
      .withChunkSize(incomingChunk.getInitialRecords().size())
      .withCreatedDate(new Date());

    return jobExecutionSourceChunkDao.save(sourceChunk, params.getTenantId())
      .compose(ar -> processRawRecordsChunk(incomingChunk, sourceChunk, jobExecution.getId(), acceptInstanceId, params))
      .map(true)
      .recover(
        e -> e instanceof PgException pgException && pgException.getSqlState().equals(UNIQUE_CONSTRAINT_VIOLATION_CODE)
             ? Future.failedFuture(new DuplicateEventException(
          String.format("Source chunk with %s id for %s jobExecution is already exists", incomingChunk.getId(),
            jobExecution.getId())))
             : Future.failedFuture(e));
  }

  private boolean isNotSupportedJobProfileExists(JobExecution jobExecution) {
    boolean isExists = false;
    List<ProfileSnapshotWrapper> childProfiles = jobExecution.getJobProfileSnapshotWrapper().getChildSnapshotWrappers();
    if (!CollectionUtils.isEmpty(childProfiles)) {
      isExists = isExistsMatchProfileToInstanceWithActionUpdateMarcBib(childProfiles);
    }
    return isExists;
  }

  private boolean isExistsMatchProfileToInstanceWithActionUpdateMarcBib(
    Collection<ProfileSnapshotWrapper> profileSnapshotWrapperList) {
    for (ProfileSnapshotWrapper profileSnapshotWrapper : profileSnapshotWrapperList) {
      if (profileSnapshotWrapper.getContentType() == MATCH_PROFILE
          && isMatchingMarcBibToInstanceRelation(profileSnapshotWrapper)) {
        ProfileSnapshotWrapper actionProfileSnapshotWrapper =
          getChildSnapshotWrapperByType(profileSnapshotWrapper, ACTION_PROFILE);
        if (actionProfileSnapshotWrapper != null) {
          ProfileSnapshotWrapper mappingProfileSnapshotWrapper =
            getChildSnapshotWrapperByType(actionProfileSnapshotWrapper, MAPPING_PROFILE);
          if (mappingProfileSnapshotWrapper != null
              && isMappingMarcBibToMarcBibRelation(mappingProfileSnapshotWrapper)) {
            return true;
          }
        }
      }
      if (!CollectionUtils.isEmpty(profileSnapshotWrapper.getChildSnapshotWrappers())) {
        return isExistsMatchProfileToInstanceWithActionUpdateMarcBib(profileSnapshotWrapper.getChildSnapshotWrappers());
      }
    }
    return false;
  }

  private ProfileSnapshotWrapper getChildSnapshotWrapperByType(ProfileSnapshotWrapper profileSnapshotWrapper,
                                                               ProfileType contentType) {
    if (!CollectionUtils.isEmpty(profileSnapshotWrapper.getChildSnapshotWrappers())) {
      List<ProfileSnapshotWrapper> childSnapshotWrappers = profileSnapshotWrapper.getChildSnapshotWrappers();
      for (ProfileSnapshotWrapper snapshotWrapper : childSnapshotWrappers) {
        if (snapshotWrapper.getContentType() == contentType) {
          return snapshotWrapper;
        }
      }
    }
    return null;
  }

  private boolean isMatchingMarcBibToInstanceRelation(ProfileSnapshotWrapper profileSnapshotWrapper) {
    boolean isMatchingRelation = false;
    MatchProfile matchProfile = extractProfile(profileSnapshotWrapper, MatchProfile.class);
    if (!CollectionUtils.isEmpty(matchProfile.getMatchDetails())) {
      MatchDetail matchDetail = matchProfile.getMatchDetails().getFirst();
      isMatchingRelation = matchDetail.getIncomingRecordType() == EntityType.MARC_BIBLIOGRAPHIC
                           && matchDetail.getExistingRecordType() == EntityType.INSTANCE;
    }
    return isMatchingRelation;
  }

  private boolean isMappingMarcBibToMarcBibRelation(ProfileSnapshotWrapper profileSnapshotWrapper) {
    MappingProfile mappingProfile = extractProfile(profileSnapshotWrapper, MappingProfile.class);
    return mappingProfile.getIncomingRecordType() == EntityType.MARC_BIBLIOGRAPHIC
           && mappingProfile.getExistingRecordType() == EntityType.MARC_BIBLIOGRAPHIC;
  }

  private <T> T extractProfile(ProfileSnapshotWrapper profileSnapshotWrapper, Class<T> clazz) {
    T profile;
    if (profileSnapshotWrapper.getContent() instanceof Map profileAsMap) {
      profile = new JsonObject(profileAsMap).mapTo(clazz);
    } else {
      profile = (T) profileSnapshotWrapper.getContent();
    }
    return profile;
  }

  private void prepareChunk(RawRecordsDto rawRecordsDto) {
    boolean isAnyRecordHasNoOrder = rawRecordsDto.getInitialRecords().stream()
      .anyMatch(initialRecord -> initialRecord.getOrder() == null);

    if (rawRecordsDto.getInitialRecords() != null && isAnyRecordHasNoOrder) {
      int firstRecordOrderOfCurrentChunk =
        rawRecordsDto.getRecordsMetadata().getCounter() - rawRecordsDto.getInitialRecords().size();

      for (InitialRecord initialRecord : rawRecordsDto.getInitialRecords()) {
        initialRecord.setOrder(firstRecordOrderOfCurrentChunk++);
      }
    }
  }
}
