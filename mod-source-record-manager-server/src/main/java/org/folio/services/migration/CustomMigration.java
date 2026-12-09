package org.folio.services.migration;

import io.vertx.core.Future;
import java.util.UUID;
import org.folio.Record;

public interface CustomMigration {

  Future<Void> migrate(String tenantId);

  UUID getMigrationId();

  int getOrder();

  Record.RecordType getRecordType();

  String getDescription();
}
