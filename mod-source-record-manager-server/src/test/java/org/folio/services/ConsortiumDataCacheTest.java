package org.folio.services;

import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.client.WireMock;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.util.Map;
import java.util.UUID;
import org.folio.dataimport.testsupport.rest.BaseWireMockTest;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.okapi.common.XOkapiHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
class ConsortiumDataCacheTest extends BaseWireMockTest {

  private static final String TENANT_ID = "diku";
  private static final String USER_TENANTS_PATH = "/user-tenants?limit=1";
  private static final String USER_TENANTS_FIELD = "userTenants";
  private static final String CENTRAL_TENANT_ID_FIELD = "centralTenantId";
  private static final String CONSORTIUM_ID_FIELD = "consortiumId";

  private ConsortiumDataCache consortiumDataCache;
  private Map<String, String> okapiHeaders;

  @BeforeEach
  void setUp(Vertx vertx) {
    consortiumDataCache = new ConsortiumDataCache(vertx);
    okapiHeaders = Map.of(
      XOkapiHeaders.TENANT.toLowerCase(), TENANT_ID,
      XOkapiHeaders.TOKEN.toLowerCase(), "token",
      XOkapiHeaders.URL.toLowerCase(), mockServerUrl());
  }

  @DisplayName("should return consortium data when tenant is in a consortium")
  @Test
  void shouldReturnConsortiumData_whenTenantIsInConsortium(VertxTestContext context) {
    // given
    String expectedCentralTenantId = "mobius";
    String expectedConsortiumId = UUID.randomUUID().toString();
    stubUserTenants(new JsonArray()
      .add(new JsonObject()
        .put(CENTRAL_TENANT_ID_FIELD, expectedCentralTenantId)
        .put(CONSORTIUM_ID_FIELD, expectedConsortiumId)));

    // when
    var future = consortiumDataCache.getConsortiumData(new ConnectionParams(okapiHeaders));

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result).hasValueSatisfying(config -> {
        assertThat(config.centralTenantId()).isEqualTo(expectedCentralTenantId);
        assertThat(config.consortiumId()).isEqualTo(expectedConsortiumId);
      });
      context.completeNow();
    })));
  }

  @DisplayName("should return empty optional when tenant from headers is not in a consortium")
  @Test
  void shouldReturnEmptyOptional_whenTenantIsNotInConsortium(VertxTestContext context) {
    // given
    stubUserTenants(JsonArray.of());

    // when
    var future = consortiumDataCache.getConsortiumData(new ConnectionParams(okapiHeaders));

    // then
    future.onComplete(context.succeeding(result -> context.verify(() -> {
      assertThat(result).isEmpty();
      context.completeNow();
    })));
  }

  @DisplayName("should return failed future when server error occurs on consortium data loading")
  @Test
  void shouldReturnFailedFuture_whenServerErrorOnLoading(VertxTestContext context) {
    // given
    WIRE_MOCK.stubFor(get(USER_TENANTS_PATH).willReturn(WireMock.serverError()));

    // when
    var future = consortiumDataCache.getConsortiumData(new ConnectionParams(okapiHeaders));

    // then
    future.onComplete(context.failingThenComplete());
  }

  private void stubUserTenants(JsonArray userTenants) {
    var userTenantsCollection = new JsonObject().put(USER_TENANTS_FIELD, userTenants);
    WIRE_MOCK.stubFor(get(USER_TENANTS_PATH)
      .willReturn(WireMock.ok().withBody(userTenantsCollection.encodePrettily())));
  }
}
