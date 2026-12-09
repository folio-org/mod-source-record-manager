package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.folio.dataimport.util.DataImportContextKeys.INCOMING_RECORD_ID;
import static org.folio.dataimport.util.DataImportContextKeys.JOB_PROFILE_SNAPSHOT_ID;
import static org.folio.rest.jaxrs.model.EntityType.EDIFACT_INVOICE;
import static org.folio.rest.jaxrs.model.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.EntityType.MARC_HOLDINGS;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.mockito.Mockito.when;

import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.folio.dataimport.util.marc.MarcRecordAnalyzer;
import org.folio.dataimport.util.marc.MarcRecordType;
import org.folio.rest.jaxrs.model.ActionProfile;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.JobProfile;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.Record.RecordType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DataImportPayloadContextBuilderImplTest {

  @Mock
  private MarcRecordAnalyzer marcRecordAnalyzer;
  @InjectMocks
  private DataImportPayloadContextBuilderImpl builder;

  private Record record;
  private ProfileSnapshotWrapper profileSnapshotWrapper;

  @BeforeEach
  void setUp() {
    record = new Record();

    JobProfile jobProfile = new JobProfile()
      .withId(UUID.randomUUID().toString())
      .withName("Create MARC Bibs")
      .withDataType(JobProfile.DataType.MARC);

    ActionProfile actionProfile = new ActionProfile()
      .withId(UUID.randomUUID().toString())
      .withName("Create MARC Bib")
      .withAction(ActionProfile.Action.CREATE)
      .withFolioRecord(ActionProfile.FolioRecord.INSTANCE);

    profileSnapshotWrapper = new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withProfileId(jobProfile.getId())
      .withContentType(JOB_PROFILE)
      .withContent(jobProfile)
      .withChildSnapshotWrappers(Collections.singletonList(
        new ProfileSnapshotWrapper()
          .withProfileId(actionProfile.getId())
          .withContentType(ACTION_PROFILE)
          .withContent(actionProfile)));
  }

  @DisplayName("should build context for MARC record")
  @ParameterizedTest(name = "{0}")
  @MethodSource("marcRecordTypes")
  void shouldBuildContext_whenRecordIsMarc(RecordType recordType, MarcRecordType marcRecordType, String leader,
                                           EntityType entityType) {
    // given
    ParsedRecord parsedRecord = parsedRecord("{\"leader\":\"" + leader + "\"}");
    String recordId = UUID.randomUUID().toString();
    record.setRecordType(recordType);
    record.setParsedRecord(parsedRecord);
    record.setId(recordId);
    when(marcRecordAnalyzer.process(toJson(parsedRecord))).thenReturn(marcRecordType);

    // when
    HashMap<String, String> context = builder.buildFrom(record, profileSnapshotWrapper.getId());

    // then
    assertThat(context).isEqualTo(expectedContext(entityType, recordId));
  }

  @DisplayName("should build context for EDIFACT invoice")
  @Test
  void shouldBuildContext_whenRecordIsEdifactInvoice() {
    // given
    String recordId = UUID.randomUUID().toString();
    record.setRecordType(RecordType.EDIFACT);
    record.setId(recordId);

    // when
    HashMap<String, String> context = builder.buildFrom(record, profileSnapshotWrapper.getId());

    // then
    assertThat(context).isEqualTo(expectedContext(EDIFACT_INVOICE, recordId));
  }

  @DisplayName("should throw NPE when MARC record has no parsed content")
  @ParameterizedTest(name = "{0}")
  @MethodSource("missingParsedRecords")
  void shouldThrowNpe_whenMarcRecordHasNoParsedContent(ParsedRecord parsedRecord) {
    // given
    record.setRecordType(RecordType.MARC_BIB);
    record.setParsedRecord(parsedRecord);

    // when // then
    assertThatThrownBy(() -> builder.buildFrom(record, profileSnapshotWrapper.getId()))
      .isInstanceOf(NullPointerException.class);
  }

  @DisplayName("should throw exception when MARC record type is unsupported")
  @Test
  void shouldThrowException_whenMarcTypeIsUnsupported() {
    // given
    ParsedRecord parsedRecord = parsedRecord("{\"leader\":\"NA\"}");
    record.setRecordType(RecordType.MARC_BIB);
    record.setParsedRecord(parsedRecord);
    when(marcRecordAnalyzer.process(toJson(parsedRecord))).thenReturn(MarcRecordType.NA);

    // when // then
    assertThatThrownBy(() -> builder.buildFrom(record, profileSnapshotWrapper.getId()))
      .isInstanceOf(IllegalStateException.class);
  }

  private static Stream<Arguments> marcRecordTypes() {
    return Stream.of(
      Arguments.of(RecordType.MARC_AUTHORITY, MarcRecordType.AUTHORITY, "authority", MARC_AUTHORITY),
      Arguments.of(RecordType.MARC_BIB, MarcRecordType.BIB, "bibliographic", MARC_BIBLIOGRAPHIC),
      Arguments.of(RecordType.MARC_HOLDING, MarcRecordType.HOLDING, "holding", MARC_HOLDINGS));
  }

  private static Stream<Named<ParsedRecord>> missingParsedRecords() {
    return Stream.of(
      Named.of("parsed record is null", null),
      Named.of("parsed record content is null", new ParsedRecord()));
  }

  private Map<String, String> expectedContext(EntityType entityType, String recordId) {
    return Map.of(
      entityType.value(), Json.encode(record),
      JOB_PROFILE_SNAPSHOT_ID, profileSnapshotWrapper.getId(),
      INCOMING_RECORD_ID, recordId);
  }

  private static ParsedRecord parsedRecord(String content) {
    return new ParsedRecord().withContent(content);
  }

  private static JsonObject toJson(ParsedRecord parsedRecord) {
    return new JsonObject(parsedRecord.getContent().toString());
  }
}
