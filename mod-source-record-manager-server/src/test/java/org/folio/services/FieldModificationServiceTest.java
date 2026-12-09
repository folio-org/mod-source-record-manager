package org.folio.services;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.LinkingRuleDto;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.afterprocessing.FieldModificationServiceImpl;
import org.folio.services.mappers.processor.MappingParametersProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class FieldModificationServiceTest {

  private static final String PARSED_CONTENT = "{\"leader\":\"00115nam  22000731a 4500\","
                                               + "\"fields\":[{\"001\":\"ybp7406411\"},"
                                               + "{\"500\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"remove\"}],"
                                               + "\"ind1\":\" \",\"ind2\":\" \"}},"
                                               + "{\"501\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"keep\"}],"
                                               + "\"ind1\":\" \",\"ind2\":\" \"}},"
                                               + "{\"507\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"remove\"}],"
                                               + "\"ind1\":\" \",\"ind2\":\" \"}}]}";

  private static final String EXPECTED_BIB_CONTENT =
    "{\"leader\":\"00118nam  22000731a 4500\","
    + "\"fields\":[{\"001\":\"ybp7406411\"},"
    + "{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}},"
    + "{\"501\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"keep\"}],\"ind1\":\" \","
    + "\"ind2\":\" \"}},"
    + "{\"507\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":\" \"}}]}";
  private static final String EXPECTED_AUTHORITY_CONTENT =
    "{\"leader\":\"00115nam  22000731a 4500\","
    + "\"fields\":[{\"001\":\"ybp7406411\"},"
    + "{\"500\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"remove\"}],\"ind1\":\" \","
    + "\"ind2\":\" \"}},"
    + "{\"501\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"keep\"}],\"ind1\":\" \","
    + "\"ind2\":\" \"}},"
    + "{\"507\":{\"subfields\":[{\"a\":\"data\"},{\"9\":\"remove\"}],\"ind1\":\" \","
    + "\"ind2\":\" \"}}]}";

  @Mock
  private MappingParametersProvider mappingParametersProvider;
  @InjectMocks
  private FieldModificationServiceImpl fieldModificationService;

  @DisplayName("should remove $9 subfields from not controlled fields of bib records only")
  @ParameterizedTest(name = "{0}")
  @MethodSource("recordTypesWithExpectedContent")
  void shouldRemoveSubfield9OnlyFromBib_whenLinkingRulesExist(Record.RecordType recordType,
                                                              String expectedParsedContent) {
    // given
    givenMappingParameters(new MappingParameters().withLinkingRules(linkingRules("500", "507")));
    var initialRecord = record(recordType);

    // when
    var actualRecord = fieldModificationService.remove9Subfields(null, singletonList(initialRecord), null)
      .result().getFirst();

    // then
    assertThat(actualRecord.getParsedRecord().getContent()).isEqualTo(expectedParsedContent);
  }

  @DisplayName("should fail when there are no linking rules")
  @ParameterizedTest(name = "{0}")
  @MethodSource("parametersWithoutLinkingRules")
  void shouldFail_whenNoLinkingRules(MappingParameters mappingParameters) {
    // given
    givenMappingParameters(mappingParameters);
    var initialRecord = record(Record.RecordType.MARC_AUTHORITY);

    // when
    var result = fieldModificationService.remove9Subfields(null, singletonList(initialRecord), null)
      .cause();

    // then
    assertThat(result)
      .isExactlyInstanceOf(IllegalStateException.class)
      .hasMessage("Can't remove $9 subfields without linking rules.");
  }

  private static Stream<Arguments> recordTypesWithExpectedContent() {
    return Stream.of(
      Arguments.of(Record.RecordType.MARC_BIB, EXPECTED_BIB_CONTENT),
      Arguments.of(Record.RecordType.MARC_AUTHORITY, EXPECTED_AUTHORITY_CONTENT));
  }

  private static Stream<Named<MappingParameters>> parametersWithoutLinkingRules() {
    return Stream.of(
      Named.of("linking rules are missing", new MappingParameters()),
      Named.of("linking rules are empty", new MappingParameters().withLinkingRules(emptyList())));
  }

  private void givenMappingParameters(MappingParameters mappingParameters) {
    when(mappingParametersProvider.get(any(), any())).thenReturn(Future.succeededFuture(mappingParameters));
  }

  private Record record(Record.RecordType recordType) {
    var parsedRecord = new ParsedRecord();
    parsedRecord.setContent(PARSED_CONTENT);
    return new Record().withId(UUID.randomUUID().toString()).withRecordType(recordType)
      .withParsedRecord(parsedRecord);
  }

  private List<LinkingRuleDto> linkingRules(String... tags) {
    return Arrays.stream(tags)
      .map(tag -> new LinkingRuleDto()
        .withBibField(tag))
      .toList();
  }
}
