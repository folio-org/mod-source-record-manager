package org.folio.dao;

import io.vertx.core.Future;
import java.util.Optional;
import org.folio.rest.jaxrs.model.JobExecutionSourceChunk;

/**
 * DAO interface for the JobExecutionSourceChunk entity.
 *
 * @see JobExecutionSourceChunk
 */
public interface JobExecutionSourceChunkDao {

  /**
   * Saves JobExecutionSourceChunk to database.
   *
   * @param jobExecutionChunk {@link JobExecutionSourceChunk} to save
   * @return future
   */
  Future<String> save(JobExecutionSourceChunk jobExecutionChunk, String tenantId);

  /**
   * Searches JobExecutionSourceChunk by id.
   *
   * @param id id of the JobExecutionSourceChunk entity
   * @return future with JobExecutionSourceChunk
   */
  Future<Optional<JobExecutionSourceChunk>> getById(String id, String tenantId);

  /**
   * Updates JobExecutionSourceChunk in DB.
   *
   * @param jobExecutionChunk entity to update
   * @return future with updated JobExecutionSourceChunk
   */
  Future<JobExecutionSourceChunk> update(JobExecutionSourceChunk jobExecutionChunk, String tenantId);

  /**
   * Deletes JobExecutionSourceChunk from DB.
   *
   * @param id id of the {@link JobExecutionSourceChunk} to delete
   * @return future with true if succeeded
   */
  Future<Boolean> delete(String id, String tenantId);

  /**
   * Checks whether all related chunks (to given job execution id) are processed
   * Each chunk is considered being processed if it has ERROR or COMPLETED state.
   *
   * @param jobExecutionId - UUID of related JobExecution
   * @param tenantId       - tenantId
   * @return - returns a boolean value, which indicates whether processing is completed
   */
  Future<Boolean> isAllChunksProcessed(String jobExecutionId, String tenantId);

  /**
   * Deletes all JobExecutionSourceChunks associated with specified jobExecution.
   *
   * @param jobExecutionId jobExecution id
   * @param tenantId       tenant id
   * @return future with true if succeeded
   */
  Future<Boolean> deleteByJobExecutionId(String jobExecutionId, String tenantId);
}
