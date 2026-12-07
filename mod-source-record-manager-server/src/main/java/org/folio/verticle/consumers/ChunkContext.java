package org.folio.verticle.consumers;

import static org.folio.dataimport.util.ConnectionParams.createSystemUserConnectionParams;
import static org.folio.dataimport.util.DataImportHeaders.CHUNK_ID;
import static org.folio.dataimport.util.DataImportHeaders.JOB_EXECUTION_ID;

import io.vertx.kafka.client.producer.KafkaHeader;
import java.util.List;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.kafka.KafkaHeaderUtils;

/**
 * Identifiers of a records chunk and connection parameters, taken from the headers of a Kafka record.
 */
public record ChunkContext(
  String jobExecutionId,
  String chunkId,
  String chunkNumber,
  ConnectionParams okapiParams
) {

  private static final String CHUNK_NUMBER_HEADER = "chunkNumber";

  public static ChunkContext from(List<KafkaHeader> kafkaHeaders) {
    var connectionParams = createSystemUserConnectionParams(KafkaHeaderUtils.kafkaHeadersToMap(kafkaHeaders));
    var connectionParamsHeaders = connectionParams.getHeaders();
    return new ChunkContext(
      connectionParamsHeaders.get(JOB_EXECUTION_ID),
      connectionParamsHeaders.get(CHUNK_ID),
      connectionParamsHeaders.get(CHUNK_NUMBER_HEADER),
      connectionParams
    );
  }
}
