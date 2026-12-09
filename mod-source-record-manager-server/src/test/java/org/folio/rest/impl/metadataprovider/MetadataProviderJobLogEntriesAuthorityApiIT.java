package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.CREATE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.DELETE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;

import io.restassured.response.ValidatableResponse;
import java.util.Map;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.support.JournalRecordBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MetadataProviderJobLogEntriesAuthorityApiIT extends AbstractJobLogEntriesApi {

  private static final String DELETE_ERROR = "Error while deleting MARC record, record is not found";

  private final String marcAuthorityId = randomId();
  private final String authorityId = randomId();

  @DisplayName("should return authority data when authority was created")
  @Test
  void shouldReturnAuthorityData_whenAuthorityWasCreated() {
    // given
    givenAuthority(CREATE);

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordId", is(marcAuthorityId))
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("relatedAuthorityInfo.actionStatus", is(ActionStatus.CREATED.value()))
      .body("relatedAuthorityInfo.idList[0]", is(authorityId))
      .body("relatedAuthorityInfo.error", emptyOrNullString())
      .body("error", emptyOrNullString());
  }

  @DisplayName("should return one log entry authority data when authority was created")
  @Test
  void shouldReturnOneLogEntryAuthorityData_whenAuthorityWasCreated() {
    // given
    givenAuthority(CREATE);

    // when
    var response = getJobLogEntries(Map.of("limit", 100, "order", "asc"));

    // then
    assertSingleAuthorityEntry(response);
  }

  @DisplayName("should return authority data when authority was deleted")
  @Test
  void shouldReturnAuthorityData_whenAuthorityWasDeleted() {
    // given
    givenAuthority(DELETE);

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordId", is(marcAuthorityId))
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("sourceRecordActionStatus", is(ActionStatus.DELETED.value()))
      .body("relatedAuthorityInfo.actionStatus", is(ActionStatus.DELETED.value()))
      .body("relatedAuthorityInfo.idList[0]", is(authorityId))
      .body("relatedAuthorityInfo.error", emptyOrNullString())
      .body("error", emptyOrNullString());
  }

  @DisplayName("should return one log entry authority data when authority was deleted")
  @Test
  void shouldReturnOneLogEntryAuthorityData_whenAuthorityWasDeleted() {
    // given
    givenAuthority(DELETE);

    // when
    var response = getJobLogEntries(Map.of("limit", 100, "order", "asc"));

    // then
    assertSingleAuthorityEntry(response)
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DELETED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.DELETED.value()))
      .body("entries[0].relatedAuthorityInfo.idList[0]", is(authorityId));
  }

  @DisplayName("should return discarded when authority deletion failed")
  @Test
  void shouldReturnDiscarded_whenAuthorityDeletionFailed() {
    // given
    save(
      parsed(),
      entry().action(DELETE, MARC_AUTHORITY).entity(marcAuthorityId, null).title(TITLE).failed(DELETE_ERROR).build(),
      entry().action(DELETE, AUTHORITY).failed(DELETE_ERROR).build());

    // when & then
    getJobLogEntries(Map.of("limit", 100, "order", "asc"))
      .body("totalRecords", is(1))
      .body("entries[0].incomingRecordId", is(incomingRecordId))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      // both the SRS record and the authority carry the failure, so the entry aggregates them
      .body("entries[0].error", containsString(DELETE_ERROR));
  }

  @DisplayName("should sort entries by action status with deleted between created and discarded")
  @Test
  void shouldSortEntriesByActionStatusWithDeletedBetweenCreatedAndDiscarded() {
    // given
    var createdRecordId = randomId();
    var deletedRecordId = randomId();
    var discardedRecordId = randomId();
    // inserted out of order, so the assertion below reflects the sort rather than the insertion order
    save(
      marcAuthority(deletedRecordId, DELETE).order(1).build(),
      marcAuthority(discardedRecordId, DELETE).order(2).failed(DELETE_ERROR).build(),
      marcAuthority(createdRecordId, CREATE).order(0).build());

    // when & then
    getJobLogEntries(Map.of("limit", 100, "sortBy", "source_record_action_status", "order", "asc"))
      .body("totalRecords", is(3))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[1].sourceRecordActionStatus", is(ActionStatus.DELETED.value()))
      .body("entries[2].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()));
  }

  private void givenAuthority(JournalRecord.ActionType actionType) {
    save(
      parsed(),
      entry().action(actionType, MARC_AUTHORITY).entity(marcAuthorityId, null).title(TITLE).build(),
      entry().action(actionType, AUTHORITY).entity(authorityId, null).build());
  }

  private JournalRecordBuilder marcAuthority(String sourceId, JournalRecord.ActionType actionType) {
    return journalRecord(jobId, sourceId).action(actionType, MARC_AUTHORITY).entity(randomId(), null).title(TITLE);
  }

  private ValidatableResponse assertSingleAuthorityEntry(ValidatableResponse response) {
    return response
      .body("totalRecords", is(1))
      .body("entries[0].incomingRecordId", is(incomingRecordId))
      .body("entries[0].sourceRecordId", is(marcAuthorityId))
      .body("entries[0].sourceRecordTitle", is(TITLE))
      .body("entries[0].sourceRecordOrder", is("0"));
  }
}
