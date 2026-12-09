package org.folio.support;

import static com.github.tomakehurst.wiremock.client.WireMock.created;
import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.noContent;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.folio.dao.IncomingRecordDaoImpl.INCOMING_RECORDS_TABLE;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.await;
import static org.folio.dataimport.testsupport.vertx.VertxTestUtil.awaitUntil;
import static org.folio.kafka.KafkaTopicNameHelper.getDefaultNameSpace;
import static org.folio.services.util.EventHandlingUtil.constructModuleName;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.folio.DataImportEventPayload;
import org.folio.HttpStatus;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.testsupport.kafka.KafkaTestEventCollector;
import org.folio.dataimport.testsupport.kafka.KafkaTestProducer;
import org.folio.dataimport.testsupport.kafka.KafkaTestRecords;
import org.folio.dataimport.testsupport.postgres.PostgresTestSupport;
import org.folio.dataimport.testsupport.rest.BaseRestTest;
import org.folio.kafka.KafkaConfig;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.DeleteJobExecutionsReq;
import org.folio.rest.jaxrs.model.DeleteJobExecutionsResp;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.File;
import org.folio.rest.jaxrs.model.InitJobExecutionsRqDto;
import org.folio.rest.jaxrs.model.InitJobExecutionsRsDto;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.StatusDto;
import org.folio.util.SharedDataUtil;
import org.folio.verticle.DataImportJournalBatchConsumerVerticle;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Base class for integration tests of this module: runs the shared raml-module-builder verticle,
 * PostgreSQL, Kafka and WireMock of {@link BaseRestTest}, stubs the other modules called by default
 * and starts every test with empty job tables.
 */
@ExtendWith(VertxExtension.class)
public abstract class AbstractIntegrationTest extends BaseRestTest {

  protected static final String TENANT_ID = "diku";
  protected static final String TOKEN = "token";
  protected static final String OKAPI_USER_ID = UUID.randomUUID().toString();
  protected static final String KAFKA_ENV = "test-env";

  protected static final String JOB_EXECUTION_PATH = "/change-manager/jobExecutions/";
  protected static final String GET_USER_URL = "/users?query=id==";
  protected static final String FILES_PATH = "src/test/resources/org/folio/rest/files.sample";
  protected static final String RECORD_PATH = "src/test/resources/org/folio/rest/record.json";
  protected static final String SNAPSHOT_SERVICE_URL = "/source-storage/snapshots";
  protected static final String RECORDS_SERVICE_URL = "/source-storage/batch/records";
  protected static final String RECORD_SERVICE_URL = "/source-storage/records";
  protected static final String PARSED_RECORDS_COLLECTION_URL = "/source-storage/batch/parsed-records";
  protected static final String PROFILE_SNAPSHOT_URL = "/data-import-profiles/jobProfileSnapshots";
  protected static final String PUBSUB_PUBLISH_URL = "/pubsub/publish";

  protected static final Duration EVENT_TIMEOUT = Duration.ofSeconds(30);
  /*
   * Points the module at WireMock and creates the topics before the module subscribes to them.
   * A topic created later is picked up only after
   * a metadata refresh and a rebalance of the consumer group, which delays its events by many seconds.
   * Declared as an extension to run after the broker has started and before the module is deployed.
   */
  @RegisterExtension
  static final BeforeAllCallback BEFORE_MODULE_START = context -> {
    // not in the static initializer: WireMock has no URL before its extension has started
    System.setProperty("OKAPI_URL", mockServerUrl());
    createModuleTopics();
  };
  private static final String[] JOB_TABLES = {
    "job_execution_source_chunks", "journal_records", INCOMING_RECORDS_TABLE, "job_execution_progress",
    "job_execution"
  };

  private static final Set<String> JOURNAL_TOPICS = new DataImportJournalBatchConsumerVerticle().getEvents().stream()
    .map(event -> KafkaTopicNameHelper.formatTopicName(KAFKA_ENV, getDefaultNameSpace(), TENANT_ID, event))
    .collect(Collectors.toSet());

  static {
    System.setProperty("ENV", KAFKA_ENV);
    // otherwise the raw chunk consumer stays paused until the flow control reset, which runs once a minute
    System.setProperty("di.flow.control.enable", "false");
  }

  protected KafkaConfig kafkaConfig;
  protected ProfileSnapshotFixtures profiles;

  private KafkaTestProducer kafkaProducer;

  @Override
  protected String getModuleName() {
    return constructModuleName();
  }

  @Override
  protected Map<String, String> getExtraSpecHeaders() {
    return Map.of(XOkapiHeaders.USER_ID, OKAPI_USER_ID, "Accept", "text/plain, application/json");
  }

  protected InitJobExecutionsRsDto constructAndPostInitJobExecutionRqDto(int filesNumber) {
    var files = new JsonObject().put("files", new JsonArray(TestResources.readString(FILES_PATH)))
      .mapTo(InitJobExecutionsRqDto.class)
      .getFiles().stream().limit(filesNumber).toList();
    var requestDto = new InitJobExecutionsRqDto()
      .withFiles(new ArrayList<>(files))
      .withUserId(OKAPI_USER_ID)
      .withSourceType(InitJobExecutionsRqDto.SourceType.FILES);
    return postInitJobExecutions(requestDto);
  }

  /**
   * Returns list of [parent, child1, ..., childN].
   */
  protected List<JobExecution> constructAndPostCompositeInitJobExecutionRqDto(String filename, int children) {
    var parent = postInitJobExecutions(compositeRequest(filename)).getJobExecutions().getFirst();
    var result = new ArrayList<>(List.of(parent));
    for (int i = 1; i <= children; i++) {
      var childRequest = compositeRequest(filename + i)
        .withParentJobId(parent.getId())
        .withJobPartNumber(i)
        .withTotalJobParts(children);
      result.add(postInitJobExecutions(childRequest).getJobExecutions().getFirst());
    }
    return result;
  }

  protected io.restassured.response.Response updateJobExecutionStatus(JobExecution jobExecution, StatusDto statusDto) {
    return putRequest(JOB_EXECUTION_PATH + jobExecution.getId() + "/status", JsonObject.mapFrom(statusDto).encode())
      .extract().response();
  }

  protected DeleteJobExecutionsResp returnDeletedJobExecutionResponse(String[] parentJobExecutionIds) {
    var deleteRequest = new DeleteJobExecutionsReq().withIds(List.of(parentJobExecutionIds));
    return given()
      .body(deleteRequest)
      .when()
      .delete(JOB_EXECUTION_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .extract().response().body().as(DeleteJobExecutionsResp.class);
  }

  protected String formatToKafkaTopicName(String eventType) {
    return formatToKafkaTopicName(eventType, TENANT_ID);
  }

  protected String formatToKafkaTopicName(String eventType, String tenantId) {
    return KafkaTopicNameHelper.formatTopicName(KAFKA_ENV, getDefaultNameSpace(), tenantId, eventType);
  }

  protected void sendEvent(ProducerRecord<String, String> producerRecord) {
    kafkaProducer.send(producerRecord);
  }

  /**
   * Waits for at least {@code count} events matching {@code predicate}. The broker is shared by all
   * test classes and keeps its history, so the predicate has to single out the events of the test.
   */
  protected List<ConsumerRecord<String, String>> awaitEvents(String topic,
                                                             Predicate<ConsumerRecord<String, String>> predicate,
                                                             int count) {
    try (var collector = newEventCollector(topic)) {
      return collector.awaitEvents(topic, predicate, count, EVENT_TIMEOUT);
    }
  }

  protected KafkaTestEventCollector newEventCollector(String topic) {
    return new KafkaTestEventCollector(KAFKA.getBootstrapServers(), "test-" + UUID.randomUUID(), List.of(topic));
  }

  protected ConsumerRecord<String, String> buildConsumerRecord(String topic, Event event) {
    return KafkaTestRecords.consumerRecord("folio", topic, Json.encode(event), recordHeaders());
  }

  protected ConsumerRecord<String, byte[]> buildConsumerRecordAsByteArray(String topic, Event event) {
    return KafkaTestRecords.consumerRecord("folio", topic,
      Json.encode(event).getBytes(StandardCharsets.UTF_8), recordHeaders());
  }

  /**
   * Waits until the journal consumer has flushed everything it has received so far. A journal record of a job
   * that has been cleared fails the whole batch it is saved in, so tests of that consumer must not share a batch
   * with records left over by earlier tests. Those records arrive from Kafka and from the event bus, and the
   * latter are not visible in the consumer lag. They are also buffered twice, by two windows of the same length.
   * So two marker events are sent one after the other: the second is processed a whole window after the first,
   * by when the earlier records have left both buffers.
   */
  protected void awaitJournalConsumerIdle() {
    Map<String, Object> config = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    try (var admin = Admin.create(config)) {
      sendMarkerAndAwaitNoLag(admin);
      sendMarkerAndAwaitNoLag(admin);
    }
  }

  private void sendMarkerAndAwaitNoLag(Admin admin) {
    sendEvent(journalMarkerEvent());
    awaitUntil(() -> Future.succeededFuture(journalConsumerLag(admin)), lag -> lag == 0, EVENT_TIMEOUT);
  }

  @BeforeAll
  void setUpModule() {
    SharedDataUtil.setIsTesting(vertx);
    kafkaConfig = KAFKA.kafkaConfig(KAFKA_ENV);
    kafkaProducer = new KafkaTestProducer(KAFKA.getBootstrapServers());
  }

  @AfterAll
  void closeKafkaProducer() {
    kafkaProducer.close();
  }

  @BeforeEach
  void resetModuleState() {
    await(PostgresTestSupport.clearTables(vertx, TENANT_ID, JOB_TABLES));
    profiles = new ProfileSnapshotFixtures();
    stubStorageModules();
    stubReferenceData();
  }

  private static void createModuleTopics() throws ExecutionException, InterruptedException {
    Map<String, Object> config = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    try (var admin = Admin.create(config)) {
      var existing = admin.listTopics().names().get();
      var missing = Stream.of(DataImportEventTypes.values())
        .map(type -> KafkaTopicNameHelper.formatTopicName(KAFKA_ENV, getDefaultNameSpace(), TENANT_ID, type.value()))
        .filter(topic -> !existing.contains(topic))
        .map(topic -> new NewTopic(topic, 1, (short) 1))
        .toList();
      admin.createTopics(missing).all().get();
    }
  }

  private static long journalConsumerLag(Admin admin) {
    try {
      var committed = admin.listConsumerGroupOffsets(journalConsumerGroupId(admin))
        .partitionsToOffsetAndMetadata().get();
      return admin.listOffsets(latestJournalOffsets(admin)).all().get().entrySet().stream()
        .mapToLong(end -> {
          var offset = committed.get(end.getKey());
          return end.getValue().offset() - (offset == null ? 0 : offset.offset());
        })
        .sum();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } catch (ExecutionException e) {
      throw new IllegalStateException(e);
    }
  }

  private void stubStorageModules() {
    var anyRecord = urlPathMatching(RECORD_SERVICE_URL + "/.*");
    var anyProfileSnapshot = urlPathMatching(PROFILE_SNAPSHOT_URL + "/.*");
    var profileSnapshot = Json.encode(profiles.profileSnapshotWrapperResponse);

    WIRE_MOCK.stubFor(post(SNAPSHOT_SERVICE_URL).willReturn(created().withBody(UUID.randomUUID().toString())));
    WIRE_MOCK.stubFor(post(RECORDS_SERVICE_URL).willReturn(created()));
    WIRE_MOCK.stubFor(put(anyRecord).willReturn(ok()));
    WIRE_MOCK.stubFor(put(PARSED_RECORDS_COLLECTION_URL).willReturn(ok()));
    WIRE_MOCK.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(anyRecord)
      .willReturn(ok().withBody(TestResources.readString(RECORD_PATH))));
    WIRE_MOCK.stubFor(put(urlPathMatching(SNAPSHOT_SERVICE_URL + "/.*")).willReturn(ok()));
    WIRE_MOCK.stubFor(post(anyProfileSnapshot).willReturn(created().withBody(profileSnapshot)));
    WIRE_MOCK.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(anyProfileSnapshot)
      .willReturn(ok().withBody(profileSnapshot)));
    WIRE_MOCK.stubFor(post(PUBSUB_PUBLISH_URL).willReturn(noContent()));
    WIRE_MOCK.stubFor(delete(urlPathMatching(SNAPSHOT_SERVICE_URL + "/.{36}/records")).willReturn(noContent()));
  }

  private void stubReferenceData() {
    var user = new JsonObject()
      .put("users", new JsonArray().add(new JsonObject()
        .put("username", "diku_admin")
        .put("personal", new JsonObject().put("firstName", "DIKU").put("lastName", "ADMINISTRATOR"))))
      .put("totalRecords", 1);
    stubGetJson(Pattern.quote(GET_USER_URL + OKAPI_USER_ID), user.encode());
    ReferenceDataStubs.RESPONSES.forEach((url, body) -> stubGetJson(Pattern.quote(url), body));
  }

  private Map<String, String> recordHeaders() {
    return Map.of(XOkapiHeaders.TENANT, TENANT_ID, XOkapiHeaders.URL, mockServerUrl(), XOkapiHeaders.TOKEN, TOKEN);
  }

  private InitJobExecutionsRqDto compositeRequest(String filename) {
    return new InitJobExecutionsRqDto()
      .withFiles(new ArrayList<>(List.of(new File().withName(filename))))
      .withUserId(OKAPI_USER_ID)
      .withSourceType(InitJobExecutionsRqDto.SourceType.COMPOSITE);
  }

  private InitJobExecutionsRsDto postInitJobExecutions(InitJobExecutionsRqDto requestDto) {
    return postRequest(JOB_EXECUTION_PATH, JsonObject.mapFrom(requestDto).encode())
      .extract().as(InitJobExecutionsRsDto.class);
  }

  private static String journalConsumerGroupId(Admin admin) throws InterruptedException, ExecutionException {
    return admin.listGroups().all().get().stream()
      .map(GroupListing::groupId)
      .filter(id -> id.contains("DataImportJournalBatchConsumerVerticle"))
      .findFirst()
      .orElseThrow();
  }

  private static Map<TopicPartition, OffsetSpec> latestJournalOffsets(Admin admin)
    throws InterruptedException, ExecutionException {
    var topics = admin.listTopics().names().get().stream()
      .filter(JOURNAL_TOPICS::contains)
      .collect(Collectors.toSet());
    return admin.describeTopics(topics).allTopicNames().get().values().stream()
      .flatMap(topic -> topic.partitions().stream()
        .map(partition -> new TopicPartition(topic.name(), partition.partition())))
      .collect(Collectors.toMap(Function.identity(), partition -> OffsetSpec.latest()));
  }

  private static ProducerRecord<String, String> journalMarkerEvent() {
    var eventType = DataImportEventTypes.DI_INVENTORY_INSTANCE_CREATED.value();
    var jobExecutionId = UUID.randomUUID().toString();
    // the context must be mappable: a mapping failure terminates the stream of the journal consumer
    var instance = new JsonObject()
      .put("id", UUID.randomUUID().toString())
      .put("snapshotId", jobExecutionId)
      .put("order", 0)
      .encode();
    var payload = new DataImportEventPayload()
      .withEventType(eventType)
      .withJobExecutionId(jobExecutionId)
      .withContext(new HashMap<>(Map.of("INSTANCE", instance, "MARC_BIBLIOGRAPHIC", instance)))
      .withTenant(TENANT_ID);
    var event = new Event()
      .withId(UUID.randomUUID().toString())
      .withEventType(eventType)
      .withEventPayload(Json.encode(payload));
    var topic = KafkaTopicNameHelper.formatTopicName(KAFKA_ENV, getDefaultNameSpace(), TENANT_ID, eventType);
    var marker = new ProducerRecord<>(topic, "key", Json.encode(event));
    marker.headers().add(XOkapiHeaders.TENANT, TENANT_ID.getBytes(StandardCharsets.UTF_8));
    marker.headers().add(XOkapiHeaders.URL, mockServerUrl().getBytes(StandardCharsets.UTF_8));
    return marker;
  }
}
