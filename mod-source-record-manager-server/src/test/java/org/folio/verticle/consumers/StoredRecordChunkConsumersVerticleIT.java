package org.folio.verticle.consumers;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.kafka.KafkaRecordPredicates.valueContains;
import static org.folio.dataimport.util.DataImportContextKeys.ERROR;
import static org.folio.dataimport.util.DataImportContextKeys.JOB_PROFILE_SNAPSHOT_ID;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_PARSED_RECORDS_CHUNK_SAVED;
import static org.folio.rest.jaxrs.model.Record.RecordType.MARC_BIB;

import com.github.tomakehurst.wiremock.client.WireMock;
import io.vertx.core.json.Json;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.folio.DataImportEventPayload;
import org.folio.HttpStatus;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobProfile;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordsBatchResponse;
import org.folio.support.AbstractIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class StoredRecordChunkConsumersVerticleIT extends AbstractIntegrationTest {
  private static final String JOB_PROFILE_ID = UUID.randomUUID().toString();
  private static final String JOB_PROFILE_PATH = "/jobProfile";

  private JobExecution jobExec;

  @BeforeEach
  void setUp() {
    WIRE_MOCK.stubFor(WireMock.get("/data-import-profiles/jobProfiles/" + JOB_PROFILE_ID + "?withRelations=false&")
      .willReturn(
        WireMock.ok().withBody(Json.encode(new JobProfile().withId(JOB_PROFILE_ID).withName("Create instance")))));

    var createdJobExecutions = constructAndPostInitJobExecutionRqDto(1).getJobExecutions();
    assertThat(createdJobExecutions).hasSize(1);
    jobExec = createdJobExecutions.getFirst();
    linkJobProfileToJobExecution();
  }

  @DisplayName("should publish di error when leader record type value is invalid")
  @Test
  void shouldPublishDiError_whenLeaderRecordTypeValueIsInvalid() {
    // given
    String parsedContentWithInvalidRecordTypeValue = "{\"leader\": \"13112c7m a2200553Ii 3900\"}";
    RecordsBatchResponse recordsBatch = getRecordsBatchResponse(parsedContentWithInvalidRecordTypeValue, 1);

    ProducerRecord<String, String> producerRecord = buildChunkEvent(recordsBatch);

    // when
    sendEvent(producerRecord);

    // then
    List<String> obtainedValues = observeValuesAndFilterByLeader("13112c7m a2200553Ii 3900", DI_ERROR, 1);
    Event obtainedEvent = Json.decodeValue(obtainedValues.getFirst(), Event.class);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_ERROR.value());
    assertThat(eventPayload.getTenant()).isEqualTo(TENANT_ID);
    assertThat(eventPayload.getContext().get(EntityType.MARC_BIBLIOGRAPHIC.value())).isNotNull();
    assertThat(eventPayload.getContext().get(ERROR)).isNotNull();
  }

  @DisplayName("should publish couple di errors when wrong payload")
  @Test
  void shouldPublishCoupleDiErrors_whenWrongPayload() {
    // given
    String wrongPayload = "{\"leader\": \"13112c7m a2200553Ii 4300\"}";
    RecordsBatchResponse recordsBatch = getRecordsBatchResponse(wrongPayload, 7);

    ProducerRecord<String, String> producerRecord = buildChunkEvent(recordsBatch);

    // when
    sendEvent(producerRecord);

    // then
    List<String> diErrorValues = observeValuesAndFilterByLeader("13112c7m a2200553Ii 4300", DI_ERROR, 7);
    assertThat(diErrorValues).hasSize(7);
  }

  @DisplayName("should publish couple of success events and couple of di error events")
  @Test
  void shouldPublishCoupleOfSuccessEventsAndCoupleOfDiErrorEvents() {
    // given
    String correctContent =
      "{\"leader\":\"00116nam  22000731a 4700\",\"fields\":[{\"003\":\"in001\"},{\"507\":{\"subfields\":[{\"a\":\"dat"
      + "a\"}],\"ind1\":\" \",\"ind2\":\" \"}},{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":"
      + "\" \"}}]}";
    String wrongContent = "{\"leader\": \"13113c7m a2200553Ii 4800\"}";

    RecordsBatchResponse correctRecords = getRecordsBatchResponse(correctContent, 3);
    RecordsBatchResponse wrongRecords = getRecordsBatchResponse(wrongContent, 7);

    RecordsBatchResponse allRecords = new RecordsBatchResponse().withTotalRecords(10)
      .withRecords(Stream.concat(correctRecords.getRecords().stream(), wrongRecords.getRecords().stream()).toList());

    ProducerRecord<String, String> producerRecord = buildChunkEvent(allRecords);

    // when
    sendEvent(producerRecord);

    // then
    List<String> successValues =
      observeValuesAndFilterByLeader("00116nam  22000731a 4700", DI_INCOMING_MARC_BIB_RECORD_PARSED, 3);
    assertThat(successValues).hasSize(3);

    List<String> diErrorValues = observeValuesAndFilterByLeader("13113c7m a2200553Ii 4800", DI_ERROR, 7);
    assertThat(diErrorValues).hasSize(7);
  }

  @DisplayName("should send events with records")
  @Test
  void shouldSendEventsWithRecords() {
    // given
    String parsedContent =
      "{\"leader\":\"00115nam  22000731a 4500\",\"fields\":[{\"003\":\"in001\"},{\"507\":{\"subfields\":[{\"a\":\"dat"
      + "a\"}],\"ind1\":\" \",\"ind2\":\" \"}},{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":"
      + "\" \"}}]}";
    RecordsBatchResponse recordsBatch = getRecordsBatchResponse(parsedContent, 1);

    ProducerRecord<String, String> producerRecord = buildChunkEvent(recordsBatch);

    // when
    sendEvent(producerRecord);

    // then
    List<String> observedValues =
      observeValuesAndFilterByLeader("00115nam  22000731a 4500", DI_INCOMING_MARC_BIB_RECORD_PARSED, 1);
    Event obtainedEvent = Json.decodeValue(observedValues.getFirst(), Event.class);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_INCOMING_MARC_BIB_RECORD_PARSED.value());
    assertThat(eventPayload.getTenant()).isEqualTo(TENANT_ID);
    assertThat(eventPayload.getContext().get(EntityType.MARC_BIBLIOGRAPHIC.value())).isNotNull();
    assertThat(eventPayload.getContext().get(JOB_PROFILE_SNAPSHOT_ID)).isNotNull();
  }

  @DisplayName("should observe only single event in case of duplicates")
  @Test
  void shouldObserveOnlySingleEventInCaseOfDuplicates() {
    // given
    String parsedContent =
      "{\"leader\":\"00115nam  22000731a 4500\",\"fields\":[{\"003\":\"in001\"},{\"507\":{\"subfields\":[{\"a\":\"dat"
      + "a\"}],\"ind1\":\" \",\"ind2\":\" \"}},{\"500\":{\"subfields\":[{\"a\":\"data\"}],\"ind1\":\" \",\"ind2\":"
      + "\" \"}}]}";
    RecordsBatchResponse recordsBatch = getRecordsBatchResponse(parsedContent, 1);

    ProducerRecord<String, String> producerRecord = buildChunkEvent(recordsBatch);

    // when
    sendEvent(producerRecord);
    sendEvent(producerRecord);

    // then
    List<String> observedValues =
      observeValuesAndFilterByLeader("00115nam  22000731a 4500", DI_INCOMING_MARC_BIB_RECORD_PARSED, 1);
    Event obtainedEvent = Json.decodeValue(observedValues.getFirst(), Event.class);
    DataImportEventPayload eventPayload =
      Json.decodeValue(obtainedEvent.getEventPayload(), DataImportEventPayload.class);
    assertThat(eventPayload.getEventType()).isEqualTo(DI_INCOMING_MARC_BIB_RECORD_PARSED.value());
  }

  private RecordsBatchResponse getRecordsBatchResponse(String parsedContent, int totalRecords) {
    var records = Stream.generate(() -> new Record()
        .withRecordType(MARC_BIB)
        .withId(UUID.randomUUID().toString())
        .withSnapshotId(jobExec.getId())
        .withParsedRecord(new ParsedRecord().withContent(parsedContent)))
      .limit(totalRecords)
      .toList();
    return new RecordsBatchResponse()
      .withTotalRecords(totalRecords)
      .withRecords(records);
  }

  private ProducerRecord<String, String> buildChunkEvent(RecordsBatchResponse recordsBatch) {
    var event = new Event().withId(UUID.randomUUID().toString()).withEventPayload(Json.encode(recordsBatch));
    var producerRecord = new ProducerRecord<>(formatToKafkaTopicName(DI_PARSED_RECORDS_CHUNK_SAVED.value()), "42",
      Json.encode(event));
    producerRecord.headers().add(XOkapiHeaders.TENANT, TENANT_ID.getBytes(UTF_8));
    producerRecord.headers().add(XOkapiHeaders.URL, mockServerUrl().getBytes(UTF_8));
    producerRecord.headers().add(XOkapiHeaders.TOKEN, TOKEN.getBytes(UTF_8));
    producerRecord.headers().add(DataImportHeaders.JOB_EXECUTION_ID, jobExec.getId().getBytes(UTF_8));
    return producerRecord;
  }

  private List<String> observeValuesAndFilterByLeader(String leader, DataImportEventTypes eventType, int count) {
    return awaitEvents(formatToKafkaTopicName(eventType.value()),
      valueContains(jobExec.getId()).and(valueContains(leader)), count)
      .stream()
      .map(ConsumerRecord::value)
      .toList();
  }

  private void linkJobProfileToJobExecution() {
    given()
      .body(new JobProfileInfo()
        .withName("MARC records")
        .withId(JOB_PROFILE_ID)
        .withDataType(JobProfileInfo.DataType.MARC))
      .when()
      .put(JOB_EXECUTION_PATH + jobExec.getId() + JOB_PROFILE_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK);
  }
}
