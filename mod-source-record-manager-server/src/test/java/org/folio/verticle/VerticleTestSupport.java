package org.folio.verticle;

import static org.folio.rest.RestVerticle.OKAPI_HEADER_TENANT;
import static org.folio.rest.RestVerticle.OKAPI_HEADER_TOKEN;

import io.vertx.core.json.Json;
import io.vertx.kafka.client.producer.KafkaHeader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.UUID;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;

/**
 * Helpers shared by the unit tests of the verticle packages. Public because the tests live in several subpackages.
 */
public final class VerticleTestSupport {

  private VerticleTestSupport() {
  }

  public static ConnectionParams okapiParams(String tenantId, String token) {
    HashMap<String, String> headers = new HashMap<>();
    headers.put(XOkapiHeaders.URL, "http://localhost");
    headers.put(XOkapiHeaders.TENANT, tenantId);
    headers.put(XOkapiHeaders.TOKEN, token);
    return new ConnectionParams(headers);
  }

  public static Event eventWithPayload(Object payload) {
    return new Event()
      .withId(UUID.randomUUID().toString())
      .withEventPayload(Json.encode(payload));
  }

  public static byte[] toKafkaValue(Event event) {
    return Json.encode(event).getBytes(StandardCharsets.UTF_8);
  }

  public static KafkaHeader tenantHeader(String tenantId) {
    return KafkaHeader.header(OKAPI_HEADER_TENANT.toLowerCase(), tenantId);
  }

  public static KafkaHeader tokenHeader(String token) {
    return KafkaHeader.header(OKAPI_HEADER_TOKEN.toLowerCase(), token);
  }

  public static KafkaHeader randomJobExecutionIdHeader() {
    return KafkaHeader.header(DataImportHeaders.JOB_EXECUTION_ID, UUID.randomUUID().toString());
  }

  public static Record recordWithParsedContentFromFile(Record.RecordType recordType, String path) throws IOException {
    return new Record()
      .withRecordType(recordType)
      .withParsedRecord(new ParsedRecord().withContent(TestResources.readString(path)));
  }

  public static Record recordFromContext(DataImportEventPayload eventPayload, EntityType entityType) {
    return Json.decodeValue(eventPayload.getContext().get(entityType.value()), Record.class);
  }
}
