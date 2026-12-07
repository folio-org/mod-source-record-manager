package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.rest.jaxrs.model.ExternalIdsHolder;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.afterprocessing.HrIdFieldService;
import org.folio.services.afterprocessing.HrIdFieldServiceImpl;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class HrIdFieldServiceTest {

  private final HrIdFieldService hrIdFieldService = new HrIdFieldServiceImpl();

  @DisplayName("should copy 001 value to a 035 field only when 001 field exists")
  @ParameterizedTest(name = "{0}")
  @MethodSource("parsedContents")
  void shouldProduceExpectedFields_whenMoving001ValueTo035(String parsedContent, String expectedParsedContent) {
    // given
    Record record = new Record().withId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord().withContent(parsedContent))
      .withGeneration(0)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder().withInstanceId("001").withInstanceHrid("in001"));

    // when
    hrIdFieldService.move001valueTo035Field(new ArrayList<>(List.of(record)));

    // then
    assertThat(record.getParsedRecord().getContent()).isEqualTo(expectedParsedContent);
  }

  private static Stream<Arguments> parsedContents() {
    return Stream.of(
      Arguments.of(Named.of("001 field exists",
          "{\"leader\":\"00115nam  22000731a 4500\",\"fields\":[{\"001\":\"in001\"},"
          + "{\"507\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
          + "{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}}]}"),
        "{\"leader\":\"00108nam  22000731a 4500\",\"fields\":[{\"001\":\"in001\"},"
        + "{\"035\":{\"subfields\":[{\"a\":\"in001\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
        + "{\"507\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
        + "{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}}]}"),
      Arguments.of(Named.of("001 field is missing",
          "{\"leader\":\"00115nam  22000731a 4500\",\"fields\":[{\"003\":\"in001\"},"
          + "{\"507\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
          + "{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}}]}"),
        "{\"leader\":\"00115nam  22000731a 4500\",\"fields\":[{\"003\":\"in001\"},"
        + "{\"507\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
        + "{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}}]}"),
      existing035Field());
  }

  private static Arguments existing035Field() {
    return Arguments.of(Named.of("035 field already exists",
        "{\"leader\":\"00115nam  22000731a 4500\",\"fields\":[{\"001\":\"12345\"},"
        + "{\"035\":{\"subfields\":[{\"a\":\"(test)data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
        + "{\"507\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
        + "{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}}]}"),
      "{\"leader\":\"00135nam  22000851a 4500\",\"fields\":[{\"001\":\"12345\"},"
      + "{\"035\":{\"subfields\":[{\"a\":\"(test)data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
      + "{\"035\":{\"subfields\":[{\"a\":\"12345\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
      + "{\"507\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
      + "{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}}]}");
  }
}
