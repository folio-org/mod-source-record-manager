package org.folio.services.util;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.json.JsonObject;
import java.util.List;
import java.util.stream.Stream;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class ParsedRecordUtilTest {

  private static final String PARSED_CONTENT =
    "{\"leader\":\"01314nam  22003851a 4500\",\"fields\":[{\"150\":{\"ind1\":\" \",\"ind2\":\" \","
    + "\"subfields\":[{\"a\":\"Black panther\"},{\"b\":\"comics\"}]}}]}";

  @DisplayName("should retrieve field data from parsed record content")
  @ParameterizedTest(name = "content is {0}")
  @MethodSource("contents")
  void shouldRetrieveData_whenContentIsPresent(Object content) {
    // given
    var parsedRecord = new ParsedRecord().withContent(content);

    // when
    var data = ParsedRecordUtil.retrieveDataByField(parsedRecord, "150");

    // then
    assertThat(data).isEqualTo("Black panther comics");
  }

  @DisplayName("should retrieve data of requested subfields only")
  @Test
  void shouldRetrieveRequestedSubfields_whenContentIsMap() {
    // given
    var parsedRecord = new ParsedRecord().withContent(new JsonObject(PARSED_CONTENT).getMap());

    // when
    var data = ParsedRecordUtil.retrieveDataByField(parsedRecord, "150", List.of("a"));

    // then
    assertThat(data).isEqualTo("Black panther");
  }

  @DisplayName("should return empty data when content is null")
  @Test
  void shouldReturnEmptyData_whenContentIsNull() {
    // given
    var parsedRecord = new ParsedRecord();

    // when
    var data = ParsedRecordUtil.retrieveDataByField(parsedRecord, "150");

    // then
    assertThat(data).isEmpty();
  }

  private static Stream<Named<Object>> contents() {
    return Stream.of(
      Named.of("JSON string", PARSED_CONTENT),
      Named.of("map", new JsonObject(PARSED_CONTENT).getMap()));
  }
}
