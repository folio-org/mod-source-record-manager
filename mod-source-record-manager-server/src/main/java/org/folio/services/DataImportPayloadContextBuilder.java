package org.folio.services;

import java.util.HashMap;
import org.folio.rest.jaxrs.model.Record;

interface DataImportPayloadContextBuilder {
  HashMap<String, String> buildFrom(Record initialRecord, String profileSnapshotWrapperId);
}
