package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.util.stream.Stream;
import org.apache.commons.io.FileUtils;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.rest.jaxrs.model.RecordsMetadata.ContentType;
import org.folio.services.parsers.ParsedResult;
import org.folio.services.parsers.RecordParser;
import org.folio.services.parsers.RecordParserBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class ParserTest {

  private static final String XML_MARC_RECORD_PATH = "src/test/resources/org/folio/services/parsers/xmlMarcRecord.xml";
  private static final String EDIFACT_RECORD_FOLDER_PATH = "src/test/resources/records/edifact";
  private static final String RAW_EDIFACT_RECORD =
    TestResources.readString("src/test/resources/records/edifact/invoice-valid.edi");
  private static final String RAW_EDIFACT_INCORRECT_RECORD =
    TestResources.readString("src/test/resources/records/edifact/invalid/invoice-incorrect.edi");
  private static final String RAW_MARC_RECORD =
    TestResources.readString("src/test/resources/records/marc/bib-journal-of-ecclesiastical-history.mrc");
  private static final String JSON_MARC_RECORD =
    TestResources.readString("src/test/resources/records/marc/bib-parsed.json");
  private static final String RAW_INCORRECT_RECORD =
    TestResources.readString("src/test/resources/records/marc/bib-incorrect.mrc");
  private static final String JSON_INCORRECT_RECORD = "{\"leader\":\"01542ccm a2200361   4500\",";
  private static final String XML_INCORRECT_RECORD =
    "<marc:record xmlns:marc=\"http://www.loc.gov/MARC21/slim\"><marc:leader>13112cam a2200553Ii 4500</marc:leader>\n"
    + "<marc:controlfield tag=\"001\">10424784</marc:controlfield>";
  private static final String XML_MARC_RECORD = TestResources.readString(XML_MARC_RECORD_PATH);
  private static final String EMPTY_RECORD = " ";
  private static final String NULL_RECORD = null;

  @DisplayName("should parse every EDIFACT record from the test records folder")
  @Test
  void shouldParseRecords_whenAllEdifactFilesAreValid() {
    // given
    RecordParser parser = RecordParserBuilder.buildParser(ContentType.EDIFACT_RAW);
    var files = FileUtils.listFiles(new File(EDIFACT_RECORD_FOLDER_PATH), new String[] {"edi"}, false);

    // when
    var results = files.stream()
      .map(file -> parser.parseRecord(TestResources.readString(file.getPath())))
      .toList();

    // then
    assertThat(results).isNotEmpty().allSatisfy(ParserTest::assertParsed);
  }

  @DisplayName("should parse record when source is valid")
  @ParameterizedTest(name = "{0}")
  @MethodSource("validSources")
  void shouldParseRecord_whenSourceIsValid(ContentType contentType, String source) {
    // given
    RecordParser parser = RecordParserBuilder.buildParser(contentType);

    // when
    ParsedResult result = parser.parseRecord(source);

    // then
    assertParsed(result);
  }

  @DisplayName("should return errors when source is invalid")
  @ParameterizedTest(name = "{0}: {1}")
  @MethodSource("invalidSources")
  void shouldReturnErrors_whenSourceIsInvalid(ContentType contentType, String source) {
    // given
    RecordParser parser = RecordParserBuilder.buildParser(contentType);

    // when
    ParsedResult result = parser.parseRecord(source);

    // then
    assertThat(result.isHasError()).isTrue();
    assertThat(result.getErrors()).isNotNull();
    assertThat(result.getErrors().encode()).isNotEmpty();
  }

  private static Stream<Arguments> validSources() {
    return Stream.of(
      Arguments.of(ContentType.EDIFACT_RAW, RAW_EDIFACT_RECORD),
      Arguments.of(ContentType.MARC_RAW, RAW_MARC_RECORD),
      Arguments.of(ContentType.MARC_JSON, JSON_MARC_RECORD),
      Arguments.of(ContentType.MARC_XML, XML_MARC_RECORD));
  }

  private static Stream<Arguments> invalidSources() {
    return Stream.of(
        Arguments.of(ContentType.EDIFACT_RAW, RAW_EDIFACT_INCORRECT_RECORD),
        Arguments.of(ContentType.MARC_RAW, RAW_INCORRECT_RECORD),
        Arguments.of(ContentType.MARC_JSON, JSON_INCORRECT_RECORD),
        Arguments.of(ContentType.MARC_XML, XML_INCORRECT_RECORD))
      .flatMap(arguments -> Stream.of(
          Named.of("incorrect source", (String) arguments.get()[1]),
          Named.of("empty source", EMPTY_RECORD),
          Named.of("null source", NULL_RECORD))
        .map(source -> Arguments.of(arguments.get()[0], source)));
  }

  private static void assertParsed(ParsedResult result) {
    assertThat(result.isHasError()).isFalse();
    assertThat(result.getParsedRecord()).isNotNull();
    assertThat(result.getParsedRecord().encode()).isNotEmpty();
  }
}
