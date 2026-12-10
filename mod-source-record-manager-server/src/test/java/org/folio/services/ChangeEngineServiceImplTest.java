package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.ActionProfile.Action.CREATE;
import static org.folio.rest.jaxrs.model.ActionProfile.FolioRecord.AUTHORITY;
import static org.folio.rest.jaxrs.model.ActionProfile.FolioRecord.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_MARC_FOR_DELETE_RECEIVED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_MARC_FOR_UPDATE_RECEIVED;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MAPPING_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MATCH_PROFILE;
import static org.folio.rest.jaxrs.model.ReactToType.MATCH;
import static org.folio.rest.jaxrs.model.ReactToType.NON_MATCH;
import static org.folio.verticle.consumers.StoredRecordChunksKafkaHandler.ACTION_FIELD;
import static org.folio.verticle.consumers.StoredRecordChunksKafkaHandler.CREATE_ACTION;
import static org.folio.verticle.consumers.StoredRecordChunksKafkaHandler.FOLIO_RECORD;
import static org.folio.verticle.consumers.StoredRecordChunksKafkaHandler.ORDER_TYPE;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.MessageProducer;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.HttpResponse;
import io.vertx.kafka.client.producer.KafkaHeader;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.MatchProfile;
import org.folio.dao.JobExecutionSourceChunkDao;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.dataimport.util.DataImportHeaders;
import org.folio.dataimport.util.marc.MarcRecordAnalyzer;
import org.folio.dataimport.util.marc.MarcRecordType;
import org.folio.kafka.KafkaConfig;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.client.SourceStorageBatchClient;
import org.folio.rest.jaxrs.model.ActionProfile;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.InitialRecord;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.JobExecutionSourceChunk;
import org.folio.rest.jaxrs.model.JobProfileInfo;
import org.folio.rest.jaxrs.model.MappingMetadataDto;
import org.folio.rest.jaxrs.model.MappingProfile;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.RawRecordsDto;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.folio.services.afterprocessing.FieldModificationService;
import org.folio.services.afterprocessing.HrIdFieldService;
import org.folio.services.journal.BatchableJournalRecord;
import org.folio.services.journal.JournalUtil;
import org.folio.services.util.EventHandlingUtil;
import org.folio.services.validation.JobProfileSnapshotValidationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class ChangeEngineServiceImplTest {

  private static final String MARC_HOLDINGS_REC_VALID =
    TestResources.readString("src/test/resources/records/marc/holdings-valid.mrc");
  private static final String MARC_HOLDINGS_REC_WITHOUT_004 =
    TestResources.readString("src/test/resources/records/marc/holdings-without-004.mrc");
  private static final String MARC_AUTHORITY_REC_VALID =
    TestResources.readString("src/test/resources/records/marc/authority-valid.mrc");
  private static final String MARC_AUTHORITY_REC_EXISTING_VALID =
    TestResources.readString("src/test/resources/records/marc/authority-existing-with-999-ff.mrc");
  private static final String MARC_AUTHORITY_REC_EXISTING_WITHOUT_FF =
    TestResources.readString("src/test/resources/records/marc/authority-existing-without-999-ff.mrc");
  private static final String MARC_BIB_REC_WITHOUT_FF =
    TestResources.readString("src/test/resources/records/marc/bib-without-999-ff.mrc");
  private static final String MARC_BIB_REC_WITH_FF =
    TestResources.readString("src/test/resources/records/marc/bib-with-999-ff-s1.mrc");
  private static final String HOLDINGS_LEADER_TYPE_C =
    TestResources.readString("src/test/resources/records/marc/holdings-leader-type-c.mrc");
  private static final String RAW_EDIFACT_RECORD_PATH = "src/test/resources/records/edifact/565751us20210122.edi";
  private static final String EXISTING_AUTHORITY_ID = "19a4f9f7-7f95-4519-a599-ba29aac00b4e";
  private static final String EXISTING_INSTANCE_ID = "29573076-a7ee-462a-8f9b-2659ab7df23c";
  private final ConnectionParams okapiConnectionParams = new ConnectionParams(Map.of(XOkapiHeaders.TENANT, "diku"));
  @Mock
  private JobExecutionSourceChunkDao jobExecutionSourceChunkDao;
  @Mock
  private JobExecutionService jobExecutionService;
  @Mock
  private MarcRecordAnalyzer marcRecordAnalyzer;
  @Mock
  private HrIdFieldService hrIdFieldService;
  @Mock
  private RecordsPublishingService recordsPublishingService;
  @Mock
  private KafkaConfig kafkaConfig;
  @Mock
  private MappingMetadataService mappingMetadataService;
  @Mock
  private JobProfileSnapshotValidationService jobProfileSnapshotValidationService;
  @Mock
  private FieldModificationService fieldModificationService;
  @Mock
  private IncomingRecordService incomingRecordService;
  @Mock
  private JournalRecordService journalRecordService;
  @Mock
  private MessageProducer<Collection<BatchableJournalRecord>> messageProducer;
  @Spy
  private Vertx vertx = JournalUtil.registerCodecs(Vertx.vertx());
  @Captor
  private ArgumentCaptor<List<KafkaHeader>> kafkaHeadersCaptor;
  @Mock
  private ConsortiumDataCache consortiumDataCache;
  @Mock
  private JobExecutionStatusCache jobExecutionStatusCache;
  private ChangeEngineServiceImpl service;

  @BeforeEach
  void setUp() {
    var keyGenerator = new DistributionKeyGenerator(10);
    service = new ChangeEngineServiceImpl(jobExecutionSourceChunkDao, jobExecutionService, marcRecordAnalyzer,
      hrIdFieldService, recordsPublishingService, mappingMetadataService, jobProfileSnapshotValidationService,
      kafkaConfig, fieldModificationService, incomingRecordService,
      new MarcHoldingsVerifier(consortiumDataCache, kafkaConfig, keyGenerator, 100), keyGenerator,
      jobExecutionStatusCache, vertx);
    ReflectionTestUtils.setField(service, "thresholdChunkSize", 100);
    ReflectionTestUtils.setField(service, "journalRecordProducer", messageProducer);

    when(jobProfileSnapshotValidationService
      .isJobProfileCompatibleWithRecordType(any(ProfileSnapshotWrapper.class), any(Record.RecordType.class)))
      .thenReturn(true);
  }

  @Test
  @DisplayName("should return a MARC holdings record when a valid holdings record is parsed")
  void shouldReturnMarcHoldingsRecord_whenHoldingsRecordIsValid() {
    // given
    givenRecordsParsedAs(MarcRecordType.HOLDING);

    // when
    var actual = parse(rawRecordsDto(MARC_HOLDINGS_REC_VALID), marcJobExecution()).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_HOLDING);
  }

  @Test
  @DisplayName("should generate authority id and HRID when a new authority record is parsed")
  void shouldGenerateAuthorityIds_whenAuthorityRecordIsNew() {
    // given
    givenRecordsParsedAs(MarcRecordType.AUTHORITY);

    // when
    var actual = parse(rawRecordsDto(MARC_AUTHORITY_REC_VALID), marcJobExecution()).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_AUTHORITY);
    assertThat(actual.getFirst().getExternalIdsHolder().getAuthorityId()).isNotNull();
    assertThat(actual.getFirst().getExternalIdsHolder().getAuthorityHrid()).isNotNull();
  }

  @Test
  @DisplayName("should keep the original authority id when the authority record has 999 ff")
  void shouldKeepOriginalAuthorityId_when999IndicatorsAreFf() {
    // given
    givenRecordsParsedAs(MarcRecordType.AUTHORITY);

    // when
    var actual = parse(rawRecordsDto(MARC_AUTHORITY_REC_EXISTING_VALID), marcJobExecution()).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_AUTHORITY);
    assertThat(actual.getFirst().getExternalIdsHolder().getAuthorityId()).isEqualTo(EXISTING_AUTHORITY_ID);
    assertThat(actual.getFirst().getExternalIdsHolder().getAuthorityHrid()).isNotNull();
  }

  @Test
  @DisplayName("should generate a new authority id when the existing 999 indicators are not ff")
  void shouldGenerateAuthorityId_whenExisting999IndicatorsAreNotFf() {
    // given
    givenRecordsParsedAs(MarcRecordType.AUTHORITY);

    // when
    var actual = parse(rawRecordsDto(MARC_AUTHORITY_REC_EXISTING_WITHOUT_FF), marcJobExecution()).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_AUTHORITY);
    assertThat(actual.getFirst().getExternalIdsHolder().getAuthorityId())
      .isNotNull()
      .isNotEqualTo(EXISTING_AUTHORITY_ID);
    assertThat(actual.getFirst().getExternalIdsHolder().getAuthorityHrid()).isNotNull();
  }

  @ParameterizedTest(name = "{2} {3}")
  @MethodSource("updateAndDeleteActions")
  @DisplayName("should return the parsed record when the job profile has an update or delete action")
  void shouldReturnParsedRecord_whenProfileHasUpdateOrDeleteAction(String rawRecord, MarcRecordType recordType,
                                                                   ActionProfile.Action action,
                                                                   ActionProfile.FolioRecord folioRecord,
                                                                   Record.RecordType expectedType) {
    // given
    givenRecordsParsedAs(recordType);
    givenRecordEventsPublished();
    var jobExecution = marcJobExecution(snapshotWith(actionWrapper(actionProfile(action, folioRecord))));

    // when
    var actual = parse(rawRecordsDto(rawRecord), jobExecution).result();

    // then
    assertSingleRecordWithoutError(actual, expectedType);
  }

  @Test
  @DisplayName("should send the order parsed event when the job profile creates an order")
  void shouldSendOrderParsedEvent_whenActionIsCreateOrder() {
    // given
    givenRecordsParsedAs(MarcRecordType.BIB);
    givenRecordEventsPublished();
    var jobExecution = marcJobExecution(snapshotWith(new ProfileSnapshotWrapper()
      .withContentType(ACTION_PROFILE)
      .withContent(Map.of(FOLIO_RECORD, ORDER_TYPE, ACTION_FIELD, CREATE_ACTION))));

    // when
    var actual = parse(rawRecordsDto(MARC_BIB_REC_WITHOUT_FF), jobExecution).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_BIB);
    verify(recordsPublishingService).sendEventsWithRecords(any(), eq(jobExecution.getId()), any(),
      eq(DI_INCOMING_MARC_BIB_FOR_ORDER_PARSED.value()), any());
  }

  @Test
  @DisplayName("should send only the delete event when the delete action is reached through a match profile")
  void shouldSendDeleteEvent_whenDeleteActionIsReachedThroughMatchProfile() {
    // given
    givenRecordsParsedAs(MarcRecordType.AUTHORITY);
    givenRecordEventsPublished();
    var deleteAction = actionWrapper(actionProfile(ActionProfile.Action.DELETE, MARC_AUTHORITY)).withReactTo(MATCH);
    var jobExecution = marcJobExecution(snapshotWith(matchWrapper(authorityMatchProfile(), deleteAction)));

    // when
    parse(rawRecordsDto(MARC_AUTHORITY_REC_VALID), jobExecution);

    // then
    verify(recordsPublishingService).sendEventsWithRecords(any(), any(), any(),
      eq(DI_MARC_FOR_DELETE_RECEIVED.value()), any());
    verify(recordsPublishingService, never()).sendEventsWithRecords(any(), any(), any(),
      eq(DI_MARC_FOR_UPDATE_RECEIVED.value()), any());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("updateEventProfiles")
  @DisplayName("should send the MARC for update event when the job profile requires an update")
  void shouldSendMarcForUpdateEvent_whenProfileRequiresUpdate(String scenario, String rawRecord,
                                                              ProfileSnapshotWrapper snapshot) {
    // given
    givenRecordsParsedAs(MarcRecordType.BIB);
    givenRecordEventsPublished();
    var jobExecution = marcJobExecution(snapshot);

    // when
    parse(rawRecordsDto(rawRecord), jobExecution);

    // then
    verify(recordsPublishingService).sendEventsWithRecords(any(), eq(jobExecution.getId()), any(),
      eq(DI_MARC_FOR_UPDATE_RECEIVED.value()), any());
  }

  @Test
  @DisplayName("should return no records and journal the error when the holdings 004 field is missing")
  void shouldReturnNoRecords_when004FieldIsMissing() {
    // given
    givenHoldingsWithoutBibReference();
    var jobExecution = marcJobExecution();

    // when
    var actual = parse(rawRecordsDto(MARC_HOLDINGS_REC_WITHOUT_004), jobExecution).result();

    // then
    assertThat(actual).isEmpty();
    verify(messageProducer, times(1)).write(any());
    verify(incomingRecordService)
      .saveBatch(argThat(
        parseJournalRecord -> parseJournalRecord.size() == 1 && parseJournalRecord.getFirst().getJobExecutionId()
          .equals(jobExecution.getId())), any());
  }

  @Test
  @DisplayName("should fill the record id Kafka header when the holdings 004 field is missing")
  void shouldFillRecordIdHeader_when004FieldIsMissing() {
    // given
    givenHoldingsWithoutBibReference();
    var rawRecordsDto = rawRecordsDto(MARC_HOLDINGS_REC_WITHOUT_004);
    var jobExecution = marcJobExecution();

    // when
    try (var mockedStatic = Mockito.mockStatic(EventHandlingUtil.class);
         var ignored = mockSourceStorageBatchClient()) {
      mockedStatic.when(
          () -> EventHandlingUtil.sendEventToKafka(any(), any(), any(), kafkaHeadersCaptor.capture(), any(), any()))
        .thenReturn(Future.succeededFuture(true));
      service.parseRawRecordsChunkForJobExecution(rawRecordsDto, jobExecution, "1", false, okapiConnectionParams)
        .result();
    }

    // then
    assertThat(kafkaHeadersCaptor.getValue())
      .extracting(KafkaHeader::key)
      .contains(DataImportHeaders.RECORD_ID);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("statusUpdateResults")
  @DisplayName("should fail when Kafka fails to send the event")
  void shouldFail_whenKafkaFailsToSendEvent(String scenario, Future<JobExecution> statusUpdateResult) {
    // given
    givenRecordsParsedAs(MarcRecordType.HOLDING);
    when(jobExecutionService.updateJobExecutionStatus(any(), any(), any())).thenReturn(statusUpdateResult);

    // when
    var actual = executeWithKafkaMock(rawRecordsDto(MARC_HOLDINGS_REC_VALID), marcJobExecution(),
      Future.failedFuture("Failed"), false);

    // then
    assertThat(actual.failed()).isTrue();
  }

  @Test
  @DisplayName("should return a MARC bib record when a bib record is parsed")
  void shouldReturnMarcBibRecord_whenBibRecordIsParsed() {
    // given
    givenRecordsParsedAs(MarcRecordType.BIB);
    givenRecordEventsPublished();

    // when
    var actual = parse(rawRecordsDto(MARC_BIB_REC_WITHOUT_FF), marcJobExecution()).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_BIB);
  }

  @Test
  @DisplayName("should return an EDIFACT record when an EDIFACT file is parsed")
  void shouldReturnEdifactRecord_whenEdifactIsParsed() {
    // given
    givenSourceChunkStored();
    givenMappingSnapshotExists();
    givenRecordEventsPublished();
    var rawRecordsDto = rawRecordsDto(TestResources.readString(RAW_EDIFACT_RECORD_PATH),
      RecordsMetadata.ContentType.EDIFACT_RAW);
    var jobExecution = jobExecution(snapshotWith(new ProfileSnapshotWrapper()), JobProfileInfo.DataType.EDIFACT);

    // when
    var actual = parse(rawRecordsDto, jobExecution).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.EDIFACT);
  }

  @Test
  @DisplayName("should take the instance id from 999 ff when accept instance id is enabled")
  void shouldTakeInstanceIdFrom999_whenAcceptInstanceIdIsEnabled() {
    // given
    givenRecordsParsedAs(MarcRecordType.BIB);
    givenRecordEventsPublished();
    var jobExecution = marcJobExecution(createInstanceSnapshot());

    // when
    var actual = executeWithKafkaMock(rawRecordsDto(MARC_BIB_REC_WITH_FF), jobExecution,
      Future.succeededFuture(true), true).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_BIB);
    assertThat(actual.getFirst().getMatchedId()).isNull();
    assertThat(actual.getFirst().getExternalIdsHolder().getInstanceId()).isEqualTo(EXISTING_INSTANCE_ID);
  }

  @Test
  @DisplayName("should ignore 999 for accept instance id when its indicators are not ff")
  void shouldIgnore999_whenIndicatorsAreNotFf() {
    // given
    givenRecordsParsedAs(MarcRecordType.BIB);
    givenRecordEventsPublished();
    var jobExecution = marcJobExecution(createInstanceSnapshot());

    // when
    var actual = executeWithKafkaMock(rawRecordsDto(MARC_BIB_REC_WITHOUT_FF), jobExecution,
      Future.succeededFuture(true), true).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_BIB);
    assertThat(actual.getFirst().getMatchedId()).isNull();
    assertThat(actual.getFirst().getExternalIdsHolder()).isNull();
  }

  @Test
  @DisplayName("should return a MARC bib record with the instance id from 999 ff")
  void shouldReturnMarcBibRecordWithInstanceId_whenRecordHas999Ff() {
    // given
    givenRecordsParsedAs(MarcRecordType.BIB);
    givenRecordEventsPublished();

    // when
    var actual = parse(rawRecordsDto(MARC_BIB_REC_WITH_FF), marcJobExecution()).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_BIB);
    assertThat(actual.getFirst().getMatchedId()).isNull();
    assertThat(actual.getFirst().getExternalIdsHolder().getInstanceId()).isEqualTo(EXISTING_INSTANCE_ID);
  }

  @Test
  @DisplayName("should not publish record events when the record type is not MARC bib")
  void shouldNotPublishRecordEvents_whenRecordTypeIsNotMarcBib() {
    // given
    givenRecordsParsedAs(MarcRecordType.HOLDING);
    var rawRecordsDto = rawRecordsDto(TestResources.readString("src/test/resources/records/marc/"
                                                               + "holdings-leader-type-u.mrc"));

    // when
    parse(rawRecordsDto, marcJobExecution(createMarcHoldingsSnapshot()));

    // then
    verify(recordsPublishingService, never()).sendEventsWithRecords(any(), any(), any(), any(), any());
  }

  @Test
  @DisplayName("should send the incoming MARC bib parsed event when a create instance action exists")
  void shouldSendMarcBibParsedEvent_whenCreateInstanceActionExists() {
    // given
    givenRecordsParsedAs(MarcRecordType.BIB);
    givenRecordEventsPublished();
    var jobExecution = marcJobExecution(createMarcHoldingsAndInstanceSnapshot());

    // when
    parse(rawRecordsDto(HOLDINGS_LEADER_TYPE_C), jobExecution);

    // then
    verify(recordsPublishingService, times(1)).sendEventsWithRecords(any(), any(), any(),
      eq(DI_INCOMING_MARC_BIB_RECORD_PARSED.value()), any());
  }

  @Test
  @DisplayName("should not publish record events when there are no parsed records")
  void shouldNotPublishRecordEvents_whenThereAreNoParsedRecords() {
    // given
    givenHoldingsWithoutBibReference();

    // when
    parse(rawRecordsDto(MARC_HOLDINGS_REC_WITHOUT_004), marcJobExecution(updateItemSnapshot()));

    // then
    verify(recordsPublishingService, never()).sendEventsWithRecords(any(), any(), any(), any(), any());
  }

  @Test
  @DisplayName("should remove $9 subfields when the action profile requires it")
  void shouldRemoveSubfield9_whenSpecified() {
    // given
    givenRecordsParsedAs(MarcRecordType.AUTHORITY);
    givenRecordEventsPublished();
    doAnswer(invocationOnMock -> Future.succeededFuture(invocationOnMock.getArgument(1)))
      .when(fieldModificationService).remove9Subfields(any(), any(), any());
    var deleteAction = actionWrapper(actionProfile(ActionProfile.Action.DELETE, MARC_AUTHORITY)
      .withRemove9Subfields(true));
    var jobExecution = marcJobExecution(snapshotWith(matchWrapper(new MatchProfile(), deleteAction)));

    // when
    var actual = parse(rawRecordsDto(MARC_AUTHORITY_REC_VALID), jobExecution).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_AUTHORITY);
    verify(fieldModificationService).remove9Subfields(eq(jobExecution.getId()), any(), any());
  }

  @Test
  @DisplayName("should not remove $9 subfields when the action profile does not require it")
  void shouldNotRemoveSubfield9_whenNotSpecified() {
    // given
    givenRecordsParsedAs(MarcRecordType.AUTHORITY);
    givenRecordEventsPublished();
    var jobExecution = marcJobExecution(snapshotWith(actionWrapper(
      actionProfile(ActionProfile.Action.DELETE, MARC_AUTHORITY).withRemove9Subfields(false))));

    // when
    var actual = parse(rawRecordsDto(MARC_AUTHORITY_REC_VALID), jobExecution).result();

    // then
    assertSingleRecordWithoutError(actual, Record.RecordType.MARC_AUTHORITY);
    verifyNoInteractions(fieldModificationService);
  }

  private static Stream<Arguments> updateAndDeleteActions() {
    return Stream.of(
      arguments(MARC_HOLDINGS_REC_VALID, MarcRecordType.HOLDING, ActionProfile.Action.UPDATE,
        ActionProfile.FolioRecord.MARC_BIBLIOGRAPHIC, Record.RecordType.MARC_HOLDING),
      arguments(MARC_AUTHORITY_REC_VALID, MarcRecordType.AUTHORITY, ActionProfile.Action.DELETE,
        MARC_AUTHORITY, Record.RecordType.MARC_AUTHORITY));
  }

  private static Stream<Arguments> updateEventProfiles() {
    var createOnNonMatch = actionWrapper(actionProfile(CREATE, AUTHORITY)).withReactTo(NON_MATCH);
    return Stream.of(
      arguments("create authority on non-match", MARC_AUTHORITY_REC_VALID,
        snapshotWith(matchWrapper(authorityMatchProfile(), createOnNonMatch))),
      arguments("only create holdings", HOLDINGS_LEADER_TYPE_C, createMarcHoldingsSnapshot()),
      arguments("only update item", HOLDINGS_LEADER_TYPE_C, updateItemSnapshot()));
  }

  private static Stream<Arguments> statusUpdateResults() {
    return Stream.of(
      arguments("job execution status updated", Future.succeededFuture(new JobExecution())),
      arguments("job execution status update failed", Future.failedFuture("Failed")));
  }

  @Test
  @DisplayName("should not mark the source chunk as ERROR when the mapping metadata snapshot fails")
  void shouldNotMarkSourceChunkAsError_whenMappingMetadataSnapshotFails() {
    // given
    when(marcRecordAnalyzer.process(any())).thenReturn(MarcRecordType.HOLDING);
    when(jobExecutionSourceChunkDao.getById(any(), any())).thenAnswer(invocation ->
      Future.succeededFuture(Optional.of(new JobExecutionSourceChunk().withProcessedAmount(0))));
    when(jobExecutionSourceChunkDao.update(any(), any()))
      .thenReturn(Future.succeededFuture(new JobExecutionSourceChunk()));
    when(mappingMetadataService.getMappingMetadataDto(anyString(), any(ConnectionParams.class)))
      .thenReturn(Future.failedFuture(new IllegalStateException("settings unavailable")));

    // when
    var actual = parse(rawRecordsDto(MARC_HOLDINGS_REC_VALID), marcJobExecution());

    // then: the failure is left to the caller, the Kafka error handler reports it per record
    assertThat(actual.failed()).isTrue();
    verify(jobExecutionSourceChunkDao, never()).update(
      argThat(chunk -> chunk.getState() == JobExecutionSourceChunk.State.ERROR), any());
  }

  private void givenSourceChunkStored() {
    when(jobExecutionSourceChunkDao.getById(any(), any()))
      .thenReturn(Future.succeededFuture(Optional.of(new JobExecutionSourceChunk())));
    when(jobExecutionSourceChunkDao.update(any(), any()))
      .thenReturn(Future.succeededFuture(new JobExecutionSourceChunk()));
  }

  private void givenMappingSnapshotExists() {
    when(mappingMetadataService.getMappingMetadataDto(anyString(), any(ConnectionParams.class)))
      .thenReturn(Future.succeededFuture(new MappingMetadataDto()));
  }

  private void givenRecordsParsedAs(MarcRecordType recordType) {
    when(marcRecordAnalyzer.process(any())).thenReturn(recordType);
    givenSourceChunkStored();
    givenMappingSnapshotExists();
  }

  /* Every record is rejected, so the mapping snapshot is never requested. */
  private void givenHoldingsWithoutBibReference() {
    when(marcRecordAnalyzer.process(any())).thenReturn(MarcRecordType.HOLDING);
    givenSourceChunkStored();
  }

  private void givenRecordEventsPublished() {
    when(recordsPublishingService.sendEventsWithRecords(any(), any(), any(), any(), any()))
      .thenReturn(Future.succeededFuture(true));
  }

  private static void assertSingleRecordWithoutError(List<Record> actual, Record.RecordType expectedType) {
    assertThat(actual).hasSize(1);
    assertThat(actual.getFirst().getRecordType()).isEqualTo(expectedType);
    assertThat(actual.getFirst().getErrorRecord()).isNull();
  }

  private static RawRecordsDto rawRecordsDto(String rawRecord) {
    return rawRecordsDto(rawRecord, RecordsMetadata.ContentType.MARC_RAW);
  }

  private static RawRecordsDto rawRecordsDto(String rawRecord, RecordsMetadata.ContentType contentType) {
    return new RawRecordsDto()
      .withId(UUID.randomUUID().toString())
      .withRecordsMetadata(new RecordsMetadata().withContentType(contentType))
      .withInitialRecords(Collections.singletonList(new InitialRecord().withRecord(rawRecord)));
  }

  private static JobExecution marcJobExecution() {
    return marcJobExecution(snapshotWith(new ProfileSnapshotWrapper()));
  }

  private static JobExecution marcJobExecution(ProfileSnapshotWrapper snapshot) {
    return jobExecution(snapshot, JobProfileInfo.DataType.MARC);
  }

  private static JobExecution jobExecution(ProfileSnapshotWrapper snapshot, JobProfileInfo.DataType dataType) {
    return new JobExecution()
      .withId(UUID.randomUUID().toString())
      .withUserId(UUID.randomUUID().toString())
      .withJobProfileSnapshotWrapper(snapshot)
      .withJobProfileInfo(new JobProfileInfo().withId(UUID.randomUUID().toString())
        .withName("test").withDataType(dataType));
  }

  private static ProfileSnapshotWrapper snapshotWith(ProfileSnapshotWrapper... children) {
    return new ProfileSnapshotWrapper().withChildSnapshotWrappers(List.of(children));
  }

  private static ProfileSnapshotWrapper jobProfileSnapshot(ProfileSnapshotWrapper... children) {
    return snapshotWith(children)
      .withId(UUID.randomUUID().toString())
      .withContentType(JOB_PROFILE)
      .withContent(new JsonObject());
  }

  private static Map<String, Object> asContent(Object profile) {
    return new JsonObject(Json.encode(profile)).getMap();
  }

  private static ActionProfile actionProfile(ActionProfile.Action action, ActionProfile.FolioRecord folioRecord) {
    return new ActionProfile()
      .withId(UUID.randomUUID().toString())
      .withAction(action)
      .withFolioRecord(folioRecord);
  }

  private static ProfileSnapshotWrapper actionWrapper(ActionProfile profile) {
    return new ProfileSnapshotWrapper()
      .withProfileId(UUID.randomUUID().toString())
      .withContentType(ACTION_PROFILE)
      .withContent(asContent(profile));
  }

  private static MatchProfile authorityMatchProfile() {
    return new MatchProfile()
      .withExistingRecordType(EntityType.MARC_AUTHORITY)
      .withIncomingRecordType(EntityType.MARC_AUTHORITY);
  }

  private static ProfileSnapshotWrapper matchWrapper(MatchProfile profile, ProfileSnapshotWrapper child) {
    return snapshotWith(child)
      .withContentType(MATCH_PROFILE)
      .withContent(asContent(profile));
  }

  private static ProfileSnapshotWrapper actionWithHoldingsMapping(ActionProfile.Action action,
                                                                  ActionProfile.FolioRecord folioRecord,
                                                                  EntityType existingRecordType) {
    var mappingProfile = new MappingProfile()
      .withId(UUID.randomUUID().toString())
      .withIncomingRecordType(EntityType.MARC_HOLDINGS)
      .withExistingRecordType(existingRecordType);
    return actionWrapper(actionProfile(action, folioRecord))
      .withChildSnapshotWrappers(Collections.singletonList(new ProfileSnapshotWrapper()
        .withProfileId(UUID.randomUUID().toString())
        .withContentType(MAPPING_PROFILE)
        .withContent(asContent(mappingProfile))));
  }

  private static ProfileSnapshotWrapper createInstanceSnapshot() {
    return jobProfileSnapshot(actionWrapper(actionProfile(CREATE, ActionProfile.FolioRecord.INSTANCE)));
  }

  private static ProfileSnapshotWrapper createMarcHoldingsSnapshot() {
    return jobProfileSnapshot(
      actionWithHoldingsMapping(CREATE, ActionProfile.FolioRecord.HOLDINGS, EntityType.HOLDINGS));
  }

  private static ProfileSnapshotWrapper updateItemSnapshot() {
    return jobProfileSnapshot(
      actionWithHoldingsMapping(ActionProfile.Action.UPDATE, ActionProfile.FolioRecord.ITEM, EntityType.ITEM));
  }

  private static ProfileSnapshotWrapper createMarcHoldingsAndInstanceSnapshot() {
    return jobProfileSnapshot(
      actionWrapper(actionProfile(CREATE, ActionProfile.FolioRecord.INSTANCE)),
      actionWithHoldingsMapping(CREATE, ActionProfile.FolioRecord.HOLDINGS, EntityType.HOLDINGS));
  }

  private Future<List<Record>> parse(RawRecordsDto rawRecordsDto, JobExecution jobExecution) {
    return executeWithKafkaMock(rawRecordsDto, jobExecution, Future.succeededFuture(true), false);
  }

  private Future<List<Record>> executeWithKafkaMock(RawRecordsDto rawRecordsDto, JobExecution jobExecution,
                                                    Future<Boolean> eventSentResult, boolean acceptInstanceId) {
    try (var mockedStatic = Mockito.mockStatic(EventHandlingUtil.class);
         var ignored = mockSourceStorageBatchClient()) {
      mockedStatic.when(() -> EventHandlingUtil.sendEventToKafka(any(), any(), any(), anyList(), any(), any()))
        .thenReturn(eventSentResult);
      return service.parseRawRecordsChunkForJobExecution(rawRecordsDto, jobExecution, "1", acceptInstanceId,
        okapiConnectionParams);
    }
  }

  /* Answers on the calling thread, as the static Kafka mock is not visible to other threads. */
  @SuppressWarnings("unchecked")
  private MockedConstruction<SourceStorageBatchClient> mockSourceStorageBatchClient() {
    return Mockito.mockConstruction(SourceStorageBatchClient.class, (client, context) ->
      doAnswer(invocation -> {
        HttpResponse<Buffer> response = mock(HttpResponse.class);
        when(response.statusCode()).thenReturn(200);
        when(response.body()).thenReturn(Buffer.buffer("{\"invalidMarcBibIds\":[]}"));
        Handler<AsyncResult<HttpResponse<Buffer>>> handler = invocation.getArgument(1);
        handler.handle(Future.succeededFuture(response));
        return null;
      }).when(client).postSourceStorageBatchVerifiedRecords(any(), any()));
  }
}
