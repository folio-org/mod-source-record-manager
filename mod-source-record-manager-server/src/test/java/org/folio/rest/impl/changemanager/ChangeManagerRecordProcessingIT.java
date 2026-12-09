package org.folio.rest.impl.changemanager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INCOMING_MARC_BIB_RECORD_PARSED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_MARC_FOR_UPDATE_RECEIVED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_RAW_RECORDS_CHUNK_PARSED;
import static org.folio.rest.jaxrs.model.EntityType.MARC_BIBLIOGRAPHIC;

import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.folio.dataimport.testsupport.io.TestResources;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.DataImportEventPayload;
import org.folio.rest.jaxrs.model.DataImportEventTypes;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordCollection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the events published while parsing records posted to the ChangeManager API.
 */
class ChangeManagerRecordProcessingIT extends ChangeManagerTestBase {

  private static final String RAW_RECORD_WITH_999_FF_S_SUBFIELD =
    TestResources.readString("src/test/resources/records/marc/bib-with-999-ff.mrc");
  private static final String MARC_AUTHORITY_RAW_RECORD_WITH_999_S_SUBFIELD =
    TestResources.readString("src/test/resources/records/marc/authority-with-999-s.mrc");
  private static final String RAW_RECORD_WITH_INVALID_LEADER =
    TestResources.readString("src/test/resources/records/marc/bib-invalid-leader.mrc");
  private static final String MARC_HOLDINGS_RAW_RECORD_WITH_999_FF_S_SUBFIELD =
    TestResources.readString("src/test/resources/records/marc/holdings-with-999-ff-s.mrc");
  private static final String DEFAULT_MARC_AUTHORITY_JOB_PROFILE_ID = "6eefa4c6-bbf7-4845-ad82-de7fc5abd0e3";

  @DisplayName("should not override 999 ff s subfield")
  @Test
  void shouldNotOverride_999_ff_s_Subfield() {
    // given
    var jobExecution = initSingleJobExecution();
    stubProfileSnapshot(profiles.matchProfileSnapshotWrapperResponse);
    assignMarcJobProfile(jobExecution.getId());

    // when
    postRecordsSuccessfully(jobExecution.getId(), marcRawRecordsDto(RAW_RECORD_WITH_999_FF_S_SUBFIELD));

    // then
    var payload = awaitPayload(DI_MARC_FOR_UPDATE_RECEIVED, jobExecution.getId());
    assertThat(payload.getContext()).isNotNull();
    assertThat(payload.getContext().get("MARC_BIBLIOGRAPHIC")).isNotNull();
    assertThat(bibRecord(payload).getString("matchedId")).isNull();
  }

  @DisplayName("should have error record when999 ffs field exists and create instance action profile")
  @Test
  void shouldHaveErrorRecord_when999ffsFieldExistsAndCreateInstanceActionProfile() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();

    // when
    postRecordsSuccessfully(jobExecution.getId(), marcRawRecordsDto(RAW_RECORD_WITH_999_FF_S_SUBFIELD));

    // then
    var payload = awaitPayload(DI_ERROR, jobExecution.getId());
    assertThat(payload.getContext()).isNotNull();
    assertThat(bibRecord(payload).getString("matchedId")).isNull();
    assertThat(bibRecord(payload).getJsonObject("errorRecord").isEmpty()).isFalse();
    assertThat(errorContext(payload).getString("error")).isEqualTo(
      "A new Instance was not created because the incoming record already contained a 999ff$s or 999ff$i field");
  }

  @DisplayName(
    "should have error record is null when999 ffs field exists and create instance action profile with non match")
  @Test
  void shouldHaveErrorRecordIsNull_when999ffsFieldExistsAndCreateInstanceActionProfileWithNonMatch() {
    // given
    var jobExecution = initSingleJobExecution();
    stubJobProfile(DEFAULT_INSTANCE_JOB_PROFILE_ID, "Default - Create instance and SRS MARC Bib");
    stubProfileSnapshot(profiles.profileCreateMarcInstanceSnapshotWrapperResponse);
    assignJobProfile(jobExecution.getId(),
      marcJobProfileInfo(DEFAULT_MARC_HOLDINGS_JOB_PROFILE_ID, "MARC records"));

    // when
    postRecordsSuccessfully(jobExecution.getId(), marcRawRecordsDto(RAW_RECORD_WITH_999_FF_S_SUBFIELD));

    // then
    var payload = awaitPayload(DI_INCOMING_MARC_BIB_RECORD_PARSED, jobExecution.getId());
    assertThat(bibRecord(payload).getString("matchedId")).isNull();
    assertThat(bibRecord(payload).getJsonObject("errorRecord")).isNull();
  }

  @DisplayName(
    "should process record when999 ffs field exists and create instance action profile is preceded by modify marc bib"
    + " action profile")
  @Test
  void shouldProcessRecord_when999ffsFieldExistsAndCreateInstanceActionProfileIsPrecededByModifyMarcBibActionProfile() {
    // given
    var jobExecution = initSingleJobExecution();
    stubProfileSnapshot(profiles.profileModifyMarcAndCreateMarcInstanceSnapshotWrapperResponse);
    assignJobProfile(jobExecution.getId(),
      marcJobProfileInfo(DEFAULT_INSTANCE_JOB_PROFILE_ID, "Create instance and SRS MARC Bib"));

    // when
    postRecordsSuccessfully(jobExecution.getId(), marcRawRecordsDto(RAW_RECORD_WITH_999_FF_S_SUBFIELD));

    // then
    var payload = awaitPayload(DI_INCOMING_MARC_BIB_RECORD_PARSED, jobExecution.getId());
    var incomingRecord = Json.decodeValue(payload.getContext().get(MARC_BIBLIOGRAPHIC.value()), Record.class);
    assertThat(incomingRecord.getMatchedId()).isNull();
    assertThat(incomingRecord.getErrorRecord()).isNull();
  }

  @DisplayName("should have error record when999 ffs field exists and create marc authority action profile")
  @Test
  void shouldHaveErrorRecord_when999ffsFieldExistsAndCreateMarcAuthorityActionProfile() {
    // given
    var jobExecution = initSingleJobExecution();
    stubJobProfile(DEFAULT_MARC_AUTHORITY_JOB_PROFILE_ID, "Default - Create SRS MARC Authority");
    stubProfileSnapshot(profiles.profileMarcAuthoritySnapshotWrapperResponse);
    assignJobProfile(jobExecution.getId(),
      marcJobProfileInfo(DEFAULT_MARC_HOLDINGS_JOB_PROFILE_ID, "MARC records"));

    // when
    postRecordsSuccessfully(jobExecution.getId(), marcRawRecordsDto(MARC_AUTHORITY_RAW_RECORD_WITH_999_S_SUBFIELD));

    // then
    assertParsedRecordRejected(jobExecution.getId(),
      "{\"error\":\"A new MARC-Authority was not created because the "
      + "incoming record already contained a 999ff$s or 999ff$i field\"}");
  }

  @DisplayName("should set error to record with invalid leader line")
  @Test
  void shouldSetErrorToRecordWithInvalidLeaderLine() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();

    // when
    postRecordsSuccessfully(jobExecution.getId(), marcRawRecordsDto(RAW_RECORD_WITH_INVALID_LEADER));

    // then
    var payload = awaitPayload(DI_ERROR, jobExecution.getId());
    assertThat(errorContext(payload).getString("message"))
      .contains("Error during analyze leader line for determining record type for record with id");
  }

  @DisplayName("should have error record when999 ffs field exists and create marc holdings action profile")
  @Test
  void shouldHaveErrorRecord_when999ffsFieldExistsAndCreateMarcHoldingsActionProfile() {
    // given
    var jobExecution = initSingleJobExecution();
    stubProfileSnapshot(profiles.profileCreateMarcHoldingsSnapshotWrapperResponse);
    assignJobProfile(jobExecution.getId(),
      marcJobProfileInfo(DEFAULT_MARC_HOLDINGS_JOB_PROFILE_ID, "MARC records"));

    // when
    postRecordsSuccessfully(jobExecution.getId(), marcRawRecordsDto(MARC_HOLDINGS_RAW_RECORD_WITH_999_FF_S_SUBFIELD));

    // then
    assertParsedRecordRejected(jobExecution.getId(),
      "{\"error\":\"A new MARC-Holding was not created because the "
      + "incoming record already contained a 999ff$s or 999ff$i field\"}");
  }

  private DataImportEventPayload awaitPayload(DataImportEventTypes eventType, String jobExecutionId) {
    var event = awaitEvent(eventType, jobExecutionId);
    assertThat(event.getEventType()).isEqualTo(eventType.value());
    return Json.decodeValue(event.getEventPayload(), DataImportEventPayload.class);
  }

  private static JsonObject bibRecord(DataImportEventPayload payload) {
    return new JsonObject(payload.getContext().get("MARC_BIBLIOGRAPHIC"));
  }

  private static JsonObject errorContext(DataImportEventPayload payload) {
    return new JsonObject(payload.getContext().get(DataImportContextKeys.ERROR));
  }

  private void assertParsedRecordRejected(String jobExecutionId, String expectedDescription) {
    var event = awaitEvent(DI_RAW_RECORDS_CHUNK_PARSED, jobExecutionId);
    assertThat(event.getEventType()).isEqualTo(DI_RAW_RECORDS_CHUNK_PARSED.value());
    var firstRecord = Json.decodeValue(event.getEventPayload(), RecordCollection.class).getRecords().getFirst();
    assertThat(firstRecord.getMatchedId()).isNull();
    assertThat(firstRecord.getErrorRecord()).isNotNull();
    assertThat(firstRecord.getErrorRecord().getDescription()).isEqualTo(expectedDescription);
  }
}
