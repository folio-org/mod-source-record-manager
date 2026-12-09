package org.folio.services.afterprocessing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.TestUtil.recordsHaveSameOrder;
import static org.folio.dataimport.util.marc.MarcConstants.FIELD_999;
import static org.folio.dataimport.util.marc.MarcConstants.SUBFIELD_I;
import static org.folio.dataimport.util.marc.MarcConstants.SUBFIELD_S;

import io.vertx.core.json.JsonObject;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class MarcRecordHolderTest {

  private static final String PARSED_RECORD_PATH =
    "src/test/resources/org/folio/services/afterprocessing/reorderedParsedRecord.json";

  @DisplayName("should keep field order when subfields are added")
  @Test
  void shouldKeepFieldOrder_whenSubfieldsAdded() {
    // given
    var content = TestResources.readString(PARSED_RECORD_PATH);
    var folioRecord = record(content);
    var sourceId = UUID.randomUUID().toString();
    var instanceId = UUID.randomUUID().toString();

    var subfields = new LinkedHashMap<Character, String>();
    subfields.put(SUBFIELD_S, sourceId);
    subfields.put(SUBFIELD_I, instanceId);

    // when
    var added = MarcRecordHolder.addSubfieldsPreservingOrder(folioRecord, FIELD_999, subfields);

    // then
    var updated = (String) folioRecord.getParsedRecord().getContent();
    assertThat(added).isTrue();
    assertThat(recordsHaveSameOrder(content, updated)).isTrue();
    assertThat(updated).contains(sourceId, instanceId);
    assertThat(new JsonObject(updated).getString("leader")).isNotEqualTo(new JsonObject(content).getString("leader"));
  }

  @DisplayName("should not change content when it can not be updated")
  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", "{fields}", "{\"leader\":\"01240cas a2200397\"}"})
  void shouldNotChangeContent_whenItCanNotBeUpdated(String content) {
    // given
    var folioRecord = record(content);

    // when
    var added = MarcRecordHolder.addSubfieldsPreservingOrder(folioRecord, FIELD_999, Map.of(SUBFIELD_I, "id"));

    // then
    assertThat(added).isFalse();
    assertThat(folioRecord.getParsedRecord().getContent()).isEqualTo(content);
  }

  @DisplayName("should not add field when record has no parsed record")
  @Test
  void shouldNotAddField_whenNoParsedRecord() {
    // given
    var folioRecord = new Record();

    // when
    var added = MarcRecordHolder.addSubfieldsPreservingOrder(folioRecord, FIELD_999, Map.of(SUBFIELD_I, "id"));

    // then
    assertThat(added).isFalse();
    assertThat(folioRecord.getParsedRecord()).isNull();
  }

  @DisplayName("should modify only data fields with the given tags")
  @Test
  void shouldModifyOnlyDataFields_whenTagsAreListed() {
    // given
    var folioRecord = record("{\"leader\":\"00115nam  22000731a 4500\",\"fields\":[{\"001\":\"ybp7406411\"},"
                             + "{\"501\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"remove\"}],\"ind1\":\" \","
                             + "\"ind2\":\" \"}},"
                             + "{\"507\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"keep\"}],\"ind1\":\" \","
                             + "\"ind2\":\" \"}}]}");

    // when
    var modified = MarcRecordHolder.modifyDataFields(folioRecord, List.of("501"),
      dataField -> dataField.getSubfields('9').forEach(dataField::removeSubfield));

    // then
    assertThat(modified).isTrue();
    assertThat((String) folioRecord.getParsedRecord().getContent()).contains("keep").doesNotContain("remove");
  }

  private static Record record(String content) {
    return new Record()
      .withId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord().withContent(content));
  }
}
