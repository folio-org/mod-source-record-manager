package org.folio.services.util;

import lombok.experimental.UtilityClass;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.Record;

@UtilityClass
public class RecordConversionUtil {

  public static final String RECORDS = "records";

  /**
   * Gets entity type by the record type.
   *
   * @param record the incoming record
   * @return entity type
   */
  public static EntityType getEntityType(Record record) {
    return switch (record.getRecordType()) {
      case MARC_BIB -> EntityType.MARC_BIBLIOGRAPHIC;
      case MARC_AUTHORITY -> EntityType.MARC_AUTHORITY;
      case MARC_HOLDING -> EntityType.MARC_HOLDINGS;
      default -> EntityType.EDIFACT_INVOICE;
    };
  }
}
