package org.folio.rest.impl.mapping;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.io.IOException;
import lombok.SneakyThrows;
import org.folio.HttpStatus;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.skyscreamer.jsonassert.JSONAssert;
import org.skyscreamer.jsonassert.JSONCompareMode;

/**
 * REST tests for MappingRulesProvider.
 */
class MappingRulesProviderApiIT extends AbstractIntegrationTest {
  private static final String SERVICE_PATH = "/mapping-rules";
  private static final String MARC_BIB = "/marc-bib";
  private static final String MARC_HOLDINGS = "/marc-holdings";
  private static final String MARC_AUTHORITY = "/marc-authority";
  private static final String RESTORE = "/restore";
  private static final String DEFAULT_MARC_BIB_RULES_PATH = "src/main/resources/rules/marc_bib_rules.json";
  private static final String DEFAULT_MARC_HOLDINGS_RULES_PATH = "src/main/resources/rules/marc_holdings_rules.json";
  private static final String DEFAULT_MARC_AUTHORITY_RULES_PATH = "src/main/resources/rules/marc_authority_rules.json";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @DisplayName("should return default marc bib rules on get")
  @Test
  void shouldReturnDefaultMarcBibRulesOnGet() {
    shouldReturnDefaultMarcRulesOnGet(DEFAULT_MARC_BIB_RULES_PATH, MARC_BIB);
  }

  @DisplayName("should return default marc holdings rules on get")
  @Test
  void shouldReturnDefaultMarcHoldingsRulesOnGet() {
    shouldReturnDefaultMarcRulesOnGet(DEFAULT_MARC_HOLDINGS_RULES_PATH, MARC_HOLDINGS);
  }

  @DisplayName("should return default marc authority rules on get")
  @Test
  void shouldReturnDefaultMarcAuthorityRulesOnGet() {
    shouldReturnDefaultMarcRulesOnGet(DEFAULT_MARC_AUTHORITY_RULES_PATH, MARC_AUTHORITY);
  }

  @DisplayName("should return error on get by invalid path")
  @Test
  void shouldReturnErrorOnGetByInvalidPath() {
    // when & then
    given()
      .when()
      .get(SERVICE_PATH + "/invalid")
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should update default marc bib rules on put")
  @Test
  void shouldUpdateDefaultMarcBibRulesOnPut() throws IOException {
    shouldUpdateDefaultMarcRulesOnPut(DEFAULT_MARC_BIB_RULES_PATH, MARC_BIB);
  }

  @DisplayName("should update default marc holdings rules on put")
  @Test
  void shouldUpdateDefaultMarcHoldingsRulesOnPut() throws IOException {
    shouldUpdateDefaultMarcRulesOnPut(DEFAULT_MARC_HOLDINGS_RULES_PATH, MARC_HOLDINGS);
  }

  @DisplayName("should return bad request when sending rules in wrong format on put")
  @Test
  void shouldReturnBadRequest_whenSendingRulesInWrongFormatOnPut() {
    // given
    String expectedDefaultRules =
      given()
        .when()
        .get(SERVICE_PATH + MARC_BIB)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .extract().body().asString();
    // when
    shouldReturnBadRequestWhenTryToModifiedAuthorityRules("WRONG-RULES-FORMAT", SERVICE_PATH + MARC_BIB);
    // then
    String actualRules =
      given()
        .when()
        .get(SERVICE_PATH + MARC_BIB)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .extract().body().asString();
    assertThat(actualRules).isEqualTo(expectedDefaultRules);
  }

  @DisplayName("should restore default marc bib rules")
  @Test
  void shouldRestoreDefaultMarcBibRules() throws IOException {
    shouldRestoreDefaultMarcRules(DEFAULT_MARC_BIB_RULES_PATH, MARC_BIB);
  }

  @DisplayName("should restore default marc holdings rules")
  @Test
  void shouldRestoreDefaultMarcHoldingsRules() throws IOException {
    shouldRestoreDefaultMarcRules(DEFAULT_MARC_HOLDINGS_RULES_PATH, MARC_HOLDINGS);
  }

  @DisplayName("should return error on restore by invalid path")
  @Test
  void shouldReturnErrorOnRestoreByInvalidPath() {
    // when & then
    given()
      .when()
      .put(SERVICE_PATH + "/invalid" + RESTORE)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @DisplayName("should return bad request when try edit authority rules")
  @Test
  void shouldReturnBadRequest_whenTryEditAuthorityRules() throws IOException {
    shouldReturnBadRequestWhenTryToModifiedAuthorityRules(TestResources.readString(DEFAULT_MARC_AUTHORITY_RULES_PATH),
      SERVICE_PATH + MARC_AUTHORITY);
  }

  private void shouldReturnBadRequestWhenTryToModifiedAuthorityRules(String defaultAuthorityRules, String url) {
    given()
      .body(defaultAuthorityRules)
      .when()
      .put(url)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @SneakyThrows
  private void shouldReturnDefaultMarcRulesOnGet(String defaultMarcBibRulesPath, String recordType) {
    JsonObject expectedRules = new JsonObject(TestResources.readString(defaultMarcBibRulesPath));
    JsonObject defaultRules = new JsonObject(
      given()
        .when()
        .get(SERVICE_PATH + recordType)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .extract().body().asString());
    assertThat(defaultRules).isNotNull();
    assertThat(defaultRules.isEmpty()).isFalse();
    JSONAssert.assertEquals(expectedRules.encode(), defaultRules.encode(), JSONCompareMode.NON_EXTENSIBLE);
  }

  private void shouldUpdateDefaultMarcRulesOnPut(String defaultMarcBibRulesPath, String marcBib) throws IOException {
    // given
    String expectedRules = TestResources.readString(defaultMarcBibRulesPath);
    // when
    given()
      .body(expectedRules)
      .when()
      .put(SERVICE_PATH + marcBib)
      .then()
      .statusCode(HttpStatus.SC_OK);
    // then
    String actualRules =
      given()
        .when()
        .get(SERVICE_PATH + marcBib)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .extract().body().asString();

    assertThat(MAPPER.readTree(actualRules)).isEqualTo(MAPPER.readTree(expectedRules));
  }

  private void shouldRestoreDefaultMarcRules(String defaultMarcBibRulesPath, String recordType) throws IOException {
    // given
    JsonObject defaultRules = new JsonObject(TestResources.readString(defaultMarcBibRulesPath));
    // when
    JsonObject rulesToUpdate = new JsonObject()
      .put("999", new JsonArray()
        .add(new JsonObject()
          .put("target", "instanceTypeId")));
    JsonObject updatedRules = new JsonObject(
      given()
        .when()
        .body(rulesToUpdate.encode())
        .put(SERVICE_PATH + recordType)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .extract().body().asString());
    assertThat(updatedRules).isNotEqualTo(defaultRules);
    // then
    JsonObject restoredRules = new JsonObject(
      given()
        .when()
        .put(SERVICE_PATH + recordType + RESTORE)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .extract().body().asString());
    assertThat(restoredRules).isEqualTo(defaultRules);
  }
}
