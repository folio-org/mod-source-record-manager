package org.folio.services;

import io.vertx.core.Future;
import java.util.List;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordsMetadata;

public interface ChangeEngineService {

  /**
   * Parse raw records and save parsed result or errors to mod-source--record-storage.
   *
   * @param chunk            - {@link RawRecordsDto} chunk with list of raw records for parse
   * @param jobExecution     - JobExecution which records should be parsed
   * @param sourceChunkId    - id of the JobExecutionSourceChunk
   * @param acceptInstanceId - allow the 999ff$i field to be set and also create an instance with value in 999ff$i
   * @param params           - ConnectionParams to interact with external services
   * @return - list of Records that was parsed and saved into the source-record-storage
   */
  Future<List<Record>> parseRawRecordsChunkForJobExecution(RawRecordsDto chunk,
                                                           JobExecution jobExecution, String sourceChunkId,
                                                           boolean acceptInstanceId,
                                                           ConnectionParams params);

  /**
   * Parses the initial records of a chunk without saving or publishing anything.
   *
   * @param rawRecords        initial records
   * @param recordContentType content type of the records
   * @param jobExecution      job execution the records belong to
   * @param acceptInstanceId  whether a 999ff$i field is accepted
   * @param sourceChunkId     id of the chunk, used for logging
   * @return parsed records, with the error data for records that failed to parse
   */
  List<Record> getParsedRecordsFromInitialRecords(List<InitialRecord> rawRecords,
                                                  RecordsMetadata.ContentType recordContentType,
                                                  JobExecution jobExecution,
                                                  boolean acceptInstanceId,
                                                  String sourceChunkId);
}
