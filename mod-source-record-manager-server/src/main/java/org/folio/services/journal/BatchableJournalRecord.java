package org.folio.services.journal;

import org.apache.commons.lang3.StringUtils;
import org.folio.rest.jaxrs.model.JournalRecord;

public record BatchableJournalRecord(JournalRecord journalRecord, String tenantId) {
  public BatchableJournalRecord {
    if (StringUtils.isBlank(tenantId)) {
      throw new IllegalArgumentException("Tenant ID must be set");
    }
  }
}
