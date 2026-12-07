package org.folio.services;

import static io.vertx.core.Future.failedFuture;
import static io.vertx.core.Future.succeededFuture;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentCaptor.forClass;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import io.vertx.kafka.admin.KafkaAdminClient;
import io.vertx.kafka.admin.NewTopic;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.errors.TopicExistsException;
import org.folio.kafka.services.KafkaAdminClientService;
import org.folio.kafka.services.KafkaEnvironmentProperties;
import org.folio.kafka.services.KafkaTopic;
import org.folio.services.kafka.SrmKafkaTopicService;
import org.folio.services.kafka.support.SrmKafkaTopic;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;

@ExtendWith(VertxExtension.class)
class KafkaAdminClientServiceTest {

  private static final String STUB_TENANT = "foo-tenant";
  private final String env = KafkaEnvironmentProperties.environment();
  private final Set<String> allExpectedTopics = Set.of(
    env + ".Default.foo-tenant.DI_COMPLETED",
    env + ".Default.foo-tenant.DI_ERROR",
    env + ".Default.foo-tenant.DI_SRS_MARC_AUTHORITY_RECORD_CREATED",
    env + ".Default.foo-tenant.DI_SRS_MARC_HOLDING_RECORD_CREATED",
    env + ".Default.foo-tenant.DI_RAW_RECORDS_CHUNK_PARSED",
    env + ".Default.foo-tenant.DI_MARC_FOR_UPDATE_RECEIVED",
    env + ".Default.foo-tenant.DI_MARC_FOR_DELETE_RECEIVED",
    env + ".Default.foo-tenant.DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED",
    env + ".Default.foo-tenant.DI_INCOMING_MARC_BIB_RECORD_PARSED",
    env + ".Default.foo-tenant.DI_INCOMING_EDIFACT_RECORD_PARSED",
    env + ".Default.foo-tenant.DI_JOB_COMPLETED",
    env + ".Default.foo-tenant.DI_JOB_CANCELLED"
  );
  private KafkaAdminClient mockClient;
  private Vertx vertx;
  private SrmKafkaTopicService srmKafkaTopicService;

  @BeforeEach
  void setUp() {
    vertx = mock(Vertx.class);
    mockClient = mock(KafkaAdminClient.class);
    srmKafkaTopicService = mock(SrmKafkaTopicService.class);
    KafkaTopic[] topicObjects = {
      new SrmKafkaTopic("DI_COMPLETED", 10),
      new SrmKafkaTopic("DI_ERROR", 10),
      new SrmKafkaTopic("DI_SRS_MARC_AUTHORITY_RECORD_CREATED", 10),
      new SrmKafkaTopic("DI_SRS_MARC_HOLDING_RECORD_CREATED", 10),
      new SrmKafkaTopic("DI_RAW_RECORDS_CHUNK_PARSED", 10),
      new SrmKafkaTopic("DI_MARC_FOR_UPDATE_RECEIVED", 10),
      new SrmKafkaTopic("DI_MARC_FOR_DELETE_RECEIVED", 10),
      new SrmKafkaTopic("DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED", 10),
      new SrmKafkaTopic("DI_INCOMING_MARC_BIB_RECORD_PARSED", 10),
      new SrmKafkaTopic("DI_INCOMING_EDIFACT_RECORD_PARSED", 10),
      new SrmKafkaTopic("DI_JOB_COMPLETED", 10),
      new SrmKafkaTopic("DI_JOB_CANCELLED", 10)
    };

    when(srmKafkaTopicService.createTopicObjects()).thenReturn(topicObjects);
  }

  @DisplayName("should retry and create topics when topic exists error is temporary")
  @Test
  void shouldCreateTopics_whenTopicExistsErrorIsTemporary(VertxTestContext testContext) {
    // given
    when(mockClient.createTopics(anyList()))
      .thenReturn(failedFuture(new TopicExistsException("x")))
      .thenReturn(failedFuture(new TopicExistsException("y")))
      .thenReturn(failedFuture(new TopicExistsException("z")))
      .thenReturn(succeededFuture());
    givenListAndCloseSucceed();

    // when
    var future = createKafkaTopicsAsync(mockClient);

    // then
    future.onComplete(testContext.succeeding(notUsed -> testContext.verify(() -> {
      verify(mockClient, times(4)).listTopics();
      verify(mockClient, times(4)).createTopics(anyList());
      verify(mockClient, times(1)).close();
      testContext.completeNow();
    })));
  }

  @DisplayName("should fail when topic exists error is permanent")
  @Test
  void shouldFail_whenTopicExistsErrorIsPermanent(VertxTestContext testContext) {
    // given
    when(mockClient.createTopics(anyList())).thenReturn(failedFuture(new TopicExistsException("x")));
    givenListAndCloseSucceed();

    // when
    var future = createKafkaTopicsAsync(mockClient);

    // then
    future.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertThat(e).isInstanceOf(TopicExistsException.class);
      verify(mockClient, times(1)).close();
      testContext.completeNow();
    })));
  }

  @DisplayName("should fail without retry when topic creation fails with another error")
  @Test
  void shouldFail_whenTopicCreationFailsWithOtherError(VertxTestContext testContext) {
    // given
    when(mockClient.createTopics(anyList())).thenReturn(failedFuture(new RuntimeException("err msg")));
    givenListAndCloseSucceed();

    // when
    var future = createKafkaTopicsAsync(mockClient);

    // then
    future.onComplete(testContext.failing(cause -> testContext.verify(() -> {
      assertThat(cause).hasMessage("err msg");
      verify(mockClient, times(1)).close();
      testContext.completeNow();
    })));
  }

  @DisplayName("should create all expected topics when they do not exist")
  @Test
  void shouldCreateTopics_whenTheyDoNotExist(VertxTestContext testContext) {
    // given
    when(mockClient.createTopics(anyList())).thenReturn(succeededFuture());
    givenListAndCloseSucceed();

    // when
    var future = createKafkaTopicsAsync(mockClient);

    // then
    future.onComplete(testContext.succeeding(notUsed -> testContext.verify(() -> {
      @SuppressWarnings("unchecked") final ArgumentCaptor<List<NewTopic>> createTopicsCaptor = forClass(List.class);

      verify(mockClient, times(1)).createTopics(createTopicsCaptor.capture());
      verify(mockClient, times(1)).close();

      // Only these items are expected, so implicitly checks size of list
      assertThat(getTopicNames(createTopicsCaptor)).containsExactlyInAnyOrderElementsOf(allExpectedTopics);
      testContext.completeNow();
    })));
  }

  private void givenListAndCloseSucceed() {
    when(mockClient.listTopics()).thenReturn(succeededFuture(Set.of("old")));
    when(mockClient.close()).thenReturn(succeededFuture());
  }

  private List<String> getTopicNames(ArgumentCaptor<List<NewTopic>> createTopicsCaptor) {
    return createTopicsCaptor.getAllValues().getFirst().stream()
      .map(NewTopic::getName)
      .toList();
  }

  private Future<Void> createKafkaTopicsAsync(KafkaAdminClient client) {
    try (var mocked = mockStatic(KafkaAdminClient.class)) {
      mocked.when(() -> KafkaAdminClient.create(eq(vertx), anyMap())).thenReturn(client);

      return new KafkaAdminClientService(vertx)
        .createKafkaTopics(srmKafkaTopicService.createTopicObjects(), STUB_TENANT);
    }
  }
}
