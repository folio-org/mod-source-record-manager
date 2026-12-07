package org.folio.mapping;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.json.JsonObject;
import java.io.IOException;
import java.util.List;
import org.folio.AuthorityIdentifierType;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.processing.mapping.defaultmapper.RecordMapper;
import org.folio.processing.mapping.defaultmapper.RecordMapperBuilder;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.folio.rest.jaxrs.model.CallNumberType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DefaultRulesMappingTest {

  private static final String RECORDS_PATH = "src/test/resources/org/folio/mapping/";
  private static final String DEFAULT_RULES_PATH = "src/main/resources/rules/";

  @DisplayName("should map MARC bibliographic record to instance with default rules")
  @Test
  void shouldMapInstance_whenMarcBibRecordGiven() throws IOException {
    // given
    RecordMapper<?> mapper = RecordMapperBuilder.buildMapper("MARC_BIB");
    JsonObject parsedRecord = readJson(RECORDS_PATH + "parsedBibRecord.json");
    JsonObject expectedMappedInstance = readJson(RECORDS_PATH + "mappedBibRecord.json");
    JsonObject mappingRules = readJson(DEFAULT_RULES_PATH + "marc_bib_rules.json");

    // when
    var actualInstance = mapper.mapRecord(parsedRecord, new MappingParameters(), mappingRules);

    // then
    assertThat(JsonObject.mapFrom(actualInstance).put("id", "0").encode()).isEqualTo(expectedMappedInstance.encode());
  }

  @DisplayName("should map MARC holdings record to holdings with default rules")
  @Test
  void shouldMapHoldings_whenMarcHoldingsRecordGiven() throws IOException {
    // given
    RecordMapper<?> mapper = RecordMapperBuilder.buildMapper("MARC_HOLDINGS");
    JsonObject parsedRecord = readJson(RECORDS_PATH + "parsedHoldingsRecord.json");
    JsonObject expectedMappedHoldings = readJson(RECORDS_PATH + "mappedHoldingsRecord.json");
    JsonObject mappingRules = readJson(DEFAULT_RULES_PATH + "marc_holdings_rules.json");

    // when
    var actualHoldings = mapper.mapRecord(parsedRecord, new MappingParameters()
      .withCallNumberTypes(getCallNumberTypeRefs()), mappingRules);

    // then
    assertThat(JsonObject.mapFrom(actualHoldings).put("id", "0").encode()).isEqualTo(expectedMappedHoldings.encode());
  }

  @DisplayName("should map MARC authority record to authority with default rules")
  @Test
  void shouldMapAuthority_whenMarcAuthorityRecordGiven() throws IOException {
    // given
    RecordMapper<?> mapper = RecordMapperBuilder.buildMapper("MARC_AUTHORITY");
    JsonObject parsedRecord = readJson(RECORDS_PATH + "parsedAuthorityRecord.json");
    JsonObject expectedMappedAuthority = readJson(RECORDS_PATH + "mappedAuthorityRecord.json");
    JsonObject mappingRules = readJson(DEFAULT_RULES_PATH + "marc_authority_rules.json");

    // when
    var actualAuthority = mapper.mapRecord(parsedRecord, new MappingParameters(), mappingRules);

    // then
    assertThat(JsonObject.mapFrom(actualAuthority).encode()).isEqualTo(expectedMappedAuthority.encode());
  }

  @DisplayName("should map LCCN identifiers of MARC authority record")
  @Test
  void shouldMapAuthorityLccn_whenIdentifierTypesGiven() throws IOException {
    // given
    RecordMapper<?> mapper = RecordMapperBuilder.buildMapper("MARC_AUTHORITY");
    JsonObject parsedRecord = readJson(RECORDS_PATH + "parsedAuthorityRecordLCCN.json");
    JsonObject expectedMappedAuthority = readJson(RECORDS_PATH + "mappedAuthorityRecordLCCN.json");
    JsonObject mappingRules = readJson(DEFAULT_RULES_PATH + "marc_authority_rules.json");
    var identifierType1 =
      new AuthorityIdentifierType().withName("LCCN").withCode("lccn").withId("LCCN_identifierTypeId");
    var identifierType2 = new AuthorityIdentifierType().withName("Canceled LCCN").withCode("canceled-lccn")
      .withId("CancelledLCCN_identifierTypeId");
    var mappingParameters =
      new MappingParameters().withAuthorityIdentifierTypes(List.of(identifierType1, identifierType2));

    // when
    var actualAuthority = mapper.mapRecord(parsedRecord, mappingParameters, mappingRules);

    // then
    assertThat(JsonObject.mapFrom(actualAuthority).encode()).isEqualTo(expectedMappedAuthority.encode());
  }

  @DisplayName("should map name subject metadata of MARC authority record")
  @Test
  void shouldMapSubjectMetadata_whenMarcAuthorityHasIt() throws IOException {
    // given
    RecordMapper<?> mapper = RecordMapperBuilder.buildMapper("MARC_AUTHORITY");
    JsonObject parsedRecord = readJson(RECORDS_PATH + "parsedAuthorityRecordSubjectMetadata.json");
    JsonObject expectedMappedAuthority = readJson(RECORDS_PATH + "mappedAuthorityRecordSubjectMetadata.json");
    JsonObject mappingRules = readJson(DEFAULT_RULES_PATH + "marc_authority_rules.json");

    // when
    var actualAuthority = mapper.mapRecord(parsedRecord, new MappingParameters(), mappingRules);

    // then
    assertThat(JsonObject.mapFrom(actualAuthority).encode()).isEqualTo(expectedMappedAuthority.encode());
  }

  private List<CallNumberType> getCallNumberTypeRefs() {
    return List.of(
      new CallNumberType().withName("Library of Congress classification")
        .withId("95467209-6d7b-468b-94df-0f5d7ad2747d")
    );
  }

  private JsonObject readJson(String filePath) throws IOException {
    return new JsonObject(TestResources.readString(filePath));
  }
}
