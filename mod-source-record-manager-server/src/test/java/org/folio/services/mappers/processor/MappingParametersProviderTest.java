package org.folio.services.mappers.processor;

import static com.github.tomakehurst.wiremock.client.WireMock.absent;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.matching.StringValuePattern;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.util.Collections;
import java.util.HashMap;
import org.folio.LinkingRuleDto;
import org.folio.dataimport.testsupport.rest.BaseWireMockTest;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.processing.mapping.defaultmapper.processor.parameters.MappingParameters;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
public class MappingParametersProviderTest extends BaseWireMockTest {

  public static final String SYSTEM_USER_ENABLED = "SYSTEM_USER_ENABLED";
  private static final String IDENTIFIER_TYPES_URL = "/identifier-types?limit=0";
  private static final String AUTHORITY_IDENTIFIER_TYPES_URL = "/authority-identifier-types?limit=0";
  private static final String INSTANCE_TYPES_URL = "/instance-types?limit=0";
  private static final String CLASSIFICATION_TYPES_URL = "/classification-types?limit=0";
  private static final String INSTANCE_FORMATS_URL = "/instance-formats?limit=0";
  private static final String CONTRIBUTOR_TYPES_URL = "/contributor-types?limit=0";
  private static final String CONTRIBUTOR_NAME_TYPES_URL = "/contributor-name-types?limit=0";
  private static final String ELECTRONIC_ACCESS_URL = "/electronic-access-relationships?limit=0";
  private static final String INSTANCE_NOTE_TYPES_URL = "/instance-note-types?limit=0";
  private static final String INSTANCE_ALTERNATIVE_TITLE_TYPES_URL =
    "/alternative-title-types?limit=0";
  private static final String MODE_OF_ISSUANCE_TYPES_URL = "/modes-of-issuance?limit=0";
  private static final String INSTANCE_STATUSES_URL = "/instance-statuses?limit=0";
  private static final String NATURE_OF_CONTENT_TERMS_URL = "/nature-of-content-terms?limit=0";
  private static final String INSTANCE_RELATIONSHIP_TYPES_URL =
    "/instance-relationship-types?limit=0";
  private static final String HOLDINGS_TYPES_URL = "/holdings-types?limit=0";
  private static final String HOLDINGS_NOTE_TYPES_URL = "/holdings-note-types?limit=0";
  private static final String ILL_POLICIES_URL = "/ill-policies?limit=0";
  private static final String CALL_NUMBER_TYPES_URL = "/call-number-types?limit=0";
  private static final String STATISTICAL_CODES_URL = "/statistical-codes?limit=0";
  private static final String STATISTICAL_CODE_TYPES_URL = "/statistical-code-types?limit=0";
  private static final String LOCATIONS_URL = "/locations?limit=0";
  private static final String MATERIAL_TYPES_URL = "/material-types?limit=0";
  private static final String ITEM_DAMAGED_STATUSES_URL = "/item-damaged-statuses?limit=0";
  private static final String LOAN_TYPES_URL = "/loan-types?limit=0";
  private static final String ITEM_NOTE_TYPES_URL = "/item-note-types?limit=0";
  private static final String AUTHORITY_NOTE_TYPES_URL = "/authority-note-types?limit=0";
  private static final String AUTHORITY_SOURCE_FILES_URL = "/authority-source-files?limit=0";
  private static final String SUBJECT_SOURCES_URL = "/subject-sources?limit=0";
  private static final String SUBJECT_TYPES_URL = "/subject-types?limit=0";
  private static final String INSTANCE_DATE_TYPE_URL = "/instance-date-types?limit=0";
  private static final String FIELD_PROTECTION_SETTINGS_URL = "/field-protection-settings/marc?limit=0";
  private static final String TENANT_TIME_ZONE_SETTINGS_URL = "/locale";
  private static final String LINKING_RULES_URL = "/linking-rules/instance-authority";
  private static final String TENANT = "diku";
  private static final String TOKEN = "token";
  private String url;

  private MappingParametersProvider mappingParametersProvider;
  private ConnectionParams okapiConnectionParams;

  @BeforeEach
  void setUp(Vertx vertx) {
    mappingParametersProvider = new MappingParametersProvider(vertx);
    url = mockServerUrl();

    HashMap<String, String> headers = new HashMap<>();
    headers.put(XOkapiHeaders.URL, url);
    headers.put(XOkapiHeaders.TENANT, TENANT);
    headers.put(XOkapiHeaders.TOKEN, TOKEN);
    okapiConnectionParams = new ConnectionParams(headers);

    stubInstanceAndHoldingsReferenceData();
    stubItemAndSharedReferenceData();
    WIRE_MOCK.stubFor(
      get(TENANT_TIME_ZONE_SETTINGS_URL)
        .willReturn(okJson(new JsonObject().put("timezone", "").toString())));
    WIRE_MOCK.stubFor(
      get(LINKING_RULES_URL)
        .willReturn(okJson(new JsonArray().add(new LinkingRuleDto()).toString())));
  }

  @AfterEach
  void tearDown() {
    System.clearProperty(SYSTEM_USER_ENABLED);
  }

  @DisplayName("should load mapping parameters with token when mapping parameters are requested")
  @Test
  void shouldLoadParametersWithToken_whenRequested(VertxTestContext context) {
    // when
    var future = mappingParametersProvider.get("1", okapiConnectionParams);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertInitializedWithLinkingRules(result);
      verifyRequestedOnce(LINKING_RULES_URL, equalTo(TOKEN));
      verifyRequestedOnce(TENANT_TIME_ZONE_SETTINGS_URL, equalTo(TOKEN));
      verifyRequestedOnce(IDENTIFIER_TYPES_URL, equalTo(TOKEN));
      context.completeNow();
    })));
  }

  @DisplayName("should do requests without token when system user is disabled")
  @Test
  void shouldRequestWithoutToken_whenSystemUserIsDisabled(VertxTestContext context) {
    // given
    System.setProperty(SYSTEM_USER_ENABLED, "false");

    // when
    var future = mappingParametersProvider.get("1", okapiConnectionParams);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertInitializedWithLinkingRules(result);
      verifyRequestedOnce(LINKING_RULES_URL, absent());
      verifyRequestedOnce(TENANT_TIME_ZONE_SETTINGS_URL, absent());
      verifyRequestedOnce(IDENTIFIER_TYPES_URL, absent());
      context.completeNow();
    })));
  }

  @DisplayName("should return empty linking rules when linking rules response is empty")
  @Test
  void shouldReturnEmptyLinkingRules_whenApiResponseIsEmpty(VertxTestContext context) {
    // given
    WIRE_MOCK.stubFor(get(LINKING_RULES_URL).willReturn(ok()));

    // when
    var future = mappingParametersProvider.get("1", okapiConnectionParams);

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result).isNotNull();
      assertThat(result.isInitialized()).isTrue();
      assertThat(result.getLinkingRules()).isEmpty();
      context.completeNow();
    })));
  }

  @DisplayName("should return null when mapping parameters data response is unrecognized")
  @Test
  void shouldReturnNull_whenResponseIsUnrecognized(VertxTestContext context) {
    // given
    JsonObject invalidNoteTypes = new JsonObject()
      .put("instanceNoteTypes", JsonArray.of(new JsonObject().put("invalidField", "value")));
    WIRE_MOCK.stubFor(get(INSTANCE_NOTE_TYPES_URL)
      .willReturn(okJson(invalidNoteTypes.encode())));

    // when
    var future = mappingParametersProvider.get("1", okapiConnectionParams);

    // then
    future.onComplete(ar -> context.verify(() -> {
      assertThat(ar.result()).isNull();
      context.completeNow();
    }));
  }

  @Test
  @DisplayName("should fail when the settings request fails")
  void shouldFail_whenSettingsRequestFails(VertxTestContext context) {
    // given
    WIRE_MOCK.stubFor(get(IDENTIFIER_TYPES_URL).willReturn(serverError().withBody("Timeout")));

    // when
    var future = mappingParametersProvider.get("1", okapiConnectionParams);

    // then
    future.onComplete(context.failingThenComplete());
  }

  /**
   * Test that multiple requests to get the same item concurrently do not attempt to load mapping parameters
   * concurrently.
   * only one load should occur. All requests for the same cache key should return the same cache value.
   */
  @DisplayName("should load mapping parameters once when requested concurrently")
  @Test
  void shouldLoadOnce_whenRequestedConcurrently(VertxTestContext context) {
    // given
    String key = "1";

    // when
    var future = Future.all(
      mappingParametersProvider.get(key, okapiConnectionParams),
      mappingParametersProvider.get(key, okapiConnectionParams),
      mappingParametersProvider.get(key, okapiConnectionParams));

    // then
    future.onComplete(context.succeeding(cf -> context.verify(() -> {
      // should verify all the endpoints were called once, but that is a lot.
      WIRE_MOCK.verify(1, getRequestedFor(urlEqualTo(IDENTIFIER_TYPES_URL)));

      // verify that the same mapping parameters is returned
      assertThat(cf.<MappingParameters>resultAt(0)).isSameAs(cf.<MappingParameters>resultAt(1));
      assertThat(cf.<MappingParameters>resultAt(1)).isSameAs(cf.<MappingParameters>resultAt(2));
      context.completeNow();
    })));
  }

  /**
   * Test that cache keys with different okapi connection params are the equal. This is critical for the cache to work
   * efficiently.
   */
  @DisplayName("should treat cache keys as equal when only connection params differ")
  @Test
  void shouldTreatKeysAsEqual_whenOnlyConnectionParamsDiffer() {
    // given
    ConnectionParams otherParams = new ConnectionParams(Collections.emptyMap());
    assertThat(otherParams).isNotEqualTo(okapiConnectionParams);

    // when
    var key1 = new MappingParametersProvider.MappingParameterKey("key", otherParams);
    var key2 = new MappingParametersProvider.MappingParameterKey("key", okapiConnectionParams);

    // then
    assertThat(key2).isEqualTo(key1);
  }

  private static void stubEmptyCollection(String path, String collectionName) {
    WIRE_MOCK.stubFor(get(path)
      .willReturn(okJson(new JsonObject().put(collectionName, new JsonArray()).toString())));
  }

  private static void assertInitializedWithLinkingRules(MappingParameters result) {
    assertThat(result).isNotNull();
    assertThat(result.isInitialized()).isTrue();
    assertThat(result.getLinkingRules()).isNotEmpty();
  }

  private void verifyRequestedOnce(String path, StringValuePattern token) {
    WIRE_MOCK.verify(1, getRequestedFor(urlEqualTo(path))
      .withHeader(XOkapiHeaders.URL, equalTo(url))
      .withHeader(XOkapiHeaders.TENANT, equalTo(TENANT))
      .withHeader(XOkapiHeaders.TOKEN, token));
  }

  private void stubInstanceAndHoldingsReferenceData() {
    stubEmptyCollection(AUTHORITY_IDENTIFIER_TYPES_URL, "identifierTypes");
    stubEmptyCollection(IDENTIFIER_TYPES_URL, "identifierTypes");
    stubEmptyCollection(INSTANCE_TYPES_URL, "instanceTypes");
    stubEmptyCollection(CLASSIFICATION_TYPES_URL, "classificationTypes");
    stubEmptyCollection(ELECTRONIC_ACCESS_URL, "electronicAccessRelationships");
    stubEmptyCollection(INSTANCE_FORMATS_URL, "instanceFormats");
    stubEmptyCollection(CONTRIBUTOR_NAME_TYPES_URL, "contributorNameTypes");
    stubEmptyCollection(CONTRIBUTOR_TYPES_URL, "contributorTypes");
    stubEmptyCollection(INSTANCE_NOTE_TYPES_URL, "instanceNoteTypes");
    stubEmptyCollection(INSTANCE_ALTERNATIVE_TITLE_TYPES_URL, "alternativeTitleTypes");
    stubEmptyCollection(MODE_OF_ISSUANCE_TYPES_URL, "issuanceModes");
    stubEmptyCollection(INSTANCE_STATUSES_URL, "instanceStatuses");
    stubEmptyCollection(NATURE_OF_CONTENT_TERMS_URL, "natureOfContentTerms");
    stubEmptyCollection(INSTANCE_RELATIONSHIP_TYPES_URL, "instanceRelationshipTypes");
    stubEmptyCollection(HOLDINGS_TYPES_URL, "holdingsTypes");
    stubEmptyCollection(HOLDINGS_NOTE_TYPES_URL, "holdingsNoteTypes");
    stubEmptyCollection(ILL_POLICIES_URL, "illPolicies");
    stubEmptyCollection(CALL_NUMBER_TYPES_URL, "callNumberTypes");
  }

  private void stubItemAndSharedReferenceData() {
    stubEmptyCollection(STATISTICAL_CODES_URL, "statisticalCodes");
    stubEmptyCollection(STATISTICAL_CODE_TYPES_URL, "statisticalCodeTypes");
    stubEmptyCollection(LOCATIONS_URL, "locations");
    stubEmptyCollection(MATERIAL_TYPES_URL, "mtypes");
    stubEmptyCollection(ITEM_DAMAGED_STATUSES_URL, "itemDamageStatuses");
    stubEmptyCollection(LOAN_TYPES_URL, "loantypes");
    stubEmptyCollection(ITEM_NOTE_TYPES_URL, "itemNoteTypes");
    stubEmptyCollection(AUTHORITY_NOTE_TYPES_URL, "authorityNoteTypes");
    stubEmptyCollection(AUTHORITY_SOURCE_FILES_URL, "authoritySourceFiles");
    stubEmptyCollection(SUBJECT_SOURCES_URL, "subjectSources");
    stubEmptyCollection(SUBJECT_TYPES_URL, "subjectTypes");
    stubEmptyCollection(INSTANCE_DATE_TYPE_URL, "instanceDateTypes");
    stubEmptyCollection(FIELD_PROTECTION_SETTINGS_URL, "marcFieldProtectionSettings");
  }
}
