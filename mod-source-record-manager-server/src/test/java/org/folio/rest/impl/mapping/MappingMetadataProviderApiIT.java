package org.folio.rest.impl.mapping;

import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;

import com.github.tomakehurst.wiremock.client.WireMock;
import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.dao.MappingParamsSnapshotDaoImpl;
import org.folio.dao.MappingRulesSnapshotDaoImpl;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MappingMetadataProviderApiIT extends AbstractIntegrationTest {

  private static final String SERVICE_PATH = "/mapping-metadata/";
  private static final String MARC_BIB_RULES_PATH = "src/test/resources/org/folio/services/marc_bib_rules.json";
  private static final String MARC_PARAMS_PATH = "src/test/resources/org/folio/services/marc_mapping_params.json";

  private MappingRulesSnapshotDaoImpl mappingRulesSnapshotDao;
  private MappingParamsSnapshotDaoImpl mappingParamsSnapshotDao;

  @BeforeEach
  void setUp() {
    var postgresClientFactory = new PostgresClientFactory(vertx);
    mappingRulesSnapshotDao = new MappingRulesSnapshotDaoImpl(postgresClientFactory);
    mappingParamsSnapshotDao = new MappingParamsSnapshotDaoImpl(postgresClientFactory);
  }

  @DisplayName("should return not found when no metadata exist for job execution id")
  @Test
  void shouldReturnNotFound_whenNoMetadataExistForJobExecutionId() {
    // when & then
    given()
      .when()
      .get(SERVICE_PATH + UUID.randomUUID())
      .then()
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return mapping metadata on get")
  @Test
  void shouldReturnMappingMetadataOnGet() {
    // given
    String jobExecutionId = UUID.randomUUID().toString();
    await(addTestData(jobExecutionId));

    // when
    JsonObject mappingMetadata = new JsonObject(
      given()
        .when()
        .get(SERVICE_PATH + jobExecutionId)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .extract().body().asString());

    // then
    assertThat(mappingMetadata.getString("jobExecutionId")).isEqualTo(jobExecutionId);
  }

  @DisplayName("should return bad request when invalid record type")
  @Test
  void shouldReturnBadRequest_whenInvalidRecordType() {
    // when & then
    var response = given()
      .when()
      .get(SERVICE_PATH + "type/invalid-record-type")
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .extract().body().asString();

    assertThat(response).isEqualTo("Only marc-bib, marc-holdings or marc-authority supported");
  }

  @DisplayName("should return default mapping metadata by record type on get")
  @Test
  void shouldReturnDefaultMappingMetadataByRecordTypeOnGet() {
    // given
    WIRE_MOCK.stubFor(WireMock.get("/linking-rules/instance-authority")
      .willReturn(WireMock.ok().withBody(Json.encode(emptyList()))));

    JsonObject expectedRules = new JsonObject(TestResources.readString(MARC_BIB_RULES_PATH));
    JsonObject expectedParams = new JsonObject(TestResources.readString(MARC_PARAMS_PATH));

    // when & then
    JsonObject actual = new JsonObject(given()
      .when()
      .get(SERVICE_PATH + "type/marc-bib")
      .then()
      .statusCode(HttpStatus.SC_OK)
      .extract().body().asString());

    assertThat(actual).isNotNull();
    assertThat(new JsonObject(actual.getString("mappingRules"))).isEqualTo(expectedRules);
    assertThat(new JsonObject(actual.getString("mappingParams"))).isEqualTo(expectedParams);
  }

  private Future<String> saveMappingRules(String jobExecutionId) {
    var rules = new JsonObject(TestResources.readString(MARC_BIB_RULES_PATH));
    return mappingRulesSnapshotDao.save(rules, jobExecutionId, TENANT_ID);
  }

  private Future<String> saveMappingParams(String jobExecutionId) {
    var params = new JsonObject(TestResources.readString(MARC_PARAMS_PATH));
    return mappingParamsSnapshotDao.save(params.mapTo(MappingParameters.class), jobExecutionId, TENANT_ID);
  }

  private Future<String> addTestData(String jobExecutionId) {
    return saveMappingRules(jobExecutionId)
      .compose(ar -> saveMappingParams(jobExecutionId));
  }
}
