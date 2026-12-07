package org.folio.verticle.consumers.errorhandlers.payloadbuilders;

import static org.folio.rest.jaxrs.model.Record.RecordType.MARC_AUTHORITY;

import io.vertx.core.Future;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.rest.jaxrs.model.Record;
import org.folio.verticle.consumers.util.DiErrorBuilderUtil;
import org.springframework.stereotype.Component;

@Component
public class MarcAuthorityDiErrorPayloadBuilder implements DiErrorPayloadBuilder {
  @Override
  public boolean isEligible(Record.RecordType recordType) {
    return MARC_AUTHORITY == recordType;
  }

  @Override
  public Future<DataImportEventPayload> buildEventPayload(Throwable throwable,
                                                          ConnectionParams okapiParams,
                                                          String jobExecutionId,
                                                          Record currentRecord) {
    DataImportEventPayload diErrorPayload =
      DiErrorBuilderUtil.prepareDiErrorEventPayload(throwable, okapiParams, jobExecutionId, currentRecord);
    return Future.succeededFuture(DiErrorBuilderUtil.makeLightweightPayload(currentRecord, null, diErrorPayload));
  }
}
