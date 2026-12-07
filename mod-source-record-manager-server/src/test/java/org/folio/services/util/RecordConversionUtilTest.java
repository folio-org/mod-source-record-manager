package org.folio.services.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.Record;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RecordConversionUtilTest {

  @DisplayName("should return entity type matching record type")
  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({
    "MARC_BIB, MARC_BIBLIOGRAPHIC",
    "MARC_AUTHORITY, MARC_AUTHORITY",
    "MARC_HOLDING, MARC_HOLDINGS",
    "EDIFACT, EDIFACT_INVOICE"
  })
  void shouldReturnMatchingEntityType(Record.RecordType recordType, EntityType expected) {
    // given
    var record = new Record().withRecordType(recordType);

    // when
    EntityType entityType = RecordConversionUtil.getEntityType(record);

    // then
    assertThat(entityType).isEqualTo(expected);
  }
}
