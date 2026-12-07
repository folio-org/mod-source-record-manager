package org.folio.services.util;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.folio.Record;

public final class QueryPathUtil {

  private static final Map<String, Record.RecordType> QUERY_TO_RECORD_TYPE_MAP;

  static {
    QUERY_TO_RECORD_TYPE_MAP = new HashMap<>();
    QUERY_TO_RECORD_TYPE_MAP.put("marc-bib", Record.RecordType.MARC_BIB);
    QUERY_TO_RECORD_TYPE_MAP.put("marc-holdings", Record.RecordType.MARC_HOLDING);
    QUERY_TO_RECORD_TYPE_MAP.put("marc-authority", Record.RecordType.MARC_AUTHORITY);
  }

  private QueryPathUtil() {
    throw new IllegalStateException("Utility class");
  }

  /**
   * Convert string query param to {@link Record.RecordType}.
   *
   * @param queryParam String param from URL path
   * @return org.folio.Record.RecordType
   */
  public static Optional<Record.RecordType> toRecordType(String queryParam) {
    return Optional.ofNullable(QUERY_TO_RECORD_TYPE_MAP.get(queryParam));
  }
}
