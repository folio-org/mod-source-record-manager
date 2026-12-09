package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MODIFY;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_HOLDINGS;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import java.util.UUID;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Job log entries of MARC bibliographic, MARC authority and MARC holdings records: statuses and titles.
 */
class MetadataProviderRecordProcessingLogMarcStatusIT extends MetadataProviderRecordProcessingLogTestBase {

  @DisplayName("should return marc bib updated when marc bib was created and updated")
  @Test
  void shouldReturnMarcBibUpdated_whenMarcBibWasCreatedAndUpdated() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .updated(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return marc bib updated when marc bib was modified")
  @Test
  void shouldReturnMarcBibUpdated_whenMarcBibWasModified() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MODIFY, MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return marc bib created when marc bib was created in non match section")
  @Test
  void shouldReturnMarcBibCreated_whenMarcBibWasCreatedInNonMatchSection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return marc authority created when marc authority was created in non match section")
  @Test
  void shouldReturnMarcAuthorityCreated_whenMarcAuthorityWasCreatedInNonMatchSection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcAuthorityEntityId = UUID.randomUUID().toString();
    String authorityEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, MARC_AUTHORITY).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, AUTHORITY).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_AUTHORITY).entity(marcAuthorityEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId)
        .created(AUTHORITY).entity(authorityEntityId, null).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcAuthorityEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[0].relatedAuthorityInfo.idList[0]", is(authorityEntityId));
  }

  @DisplayName("should return discarded for authority when authority matched with error and other authority updated")
  @Test
  void shouldReturnDiscardedForAuthority_whenAuthorityMatchedWithErrorAndOtherAuthorityUpdated() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId1 = UUID.randomUUID().toString();
    String sourceRecordId2 = UUID.randomUUID().toString();
    String marcAuthorityId = UUID.randomUUID().toString();
    String errorMessage = "error message";
    String recordTitle = "test title";

    saveUpdatedAndFailedToMatchAuthority(jobId, sourceRecordId1, sourceRecordId2, marcAuthorityId, recordTitle,
      errorMessage);

    // when & then
    getEntries(jobId, 2)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", emptyOrNullString())
      .body("entries[0].incomingRecordId", is(sourceRecordId2))
      .body("entries[0].error", is(errorMessage))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedAuthorityInfo.error", is(errorMessage))
      .body("entries[1].jobExecutionId", is(jobId))
      .body("entries[1].sourceRecordId", is(marcAuthorityId))
      .body("entries[1].incomingRecordId", is(sourceRecordId1))
      .body("entries[1].sourceRecordTitle", is(recordTitle))
      .body("entries[1].sourceRecordActionStatus", is(ActionStatus.UPDATED.value()))
      .body("entries[1].relatedAuthorityInfo.actionStatus", is(ActionStatus.UPDATED.value()));
  }

  @DisplayName("should return discarded for marc bib and instance when marc bib matched and no other action")
  @Test
  void shouldReturnDiscardedForMarcBibAndInstance_whenMarcBibMatchedAndNoOtherAction() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String entityId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId)
        .action(MATCH, MARC_BIBLIOGRAPHIC).entity(entityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, INSTANCE).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return discarded for marc bib and instance when marc bib not matched")
  @Test
  void shouldReturnDiscardedForMarcBibAndInstance_whenMarcBibNotMatched() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(NON_MATCH, INSTANCE).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return discarded for authority when authority matched and no other action")
  @Test
  void shouldReturnDiscardedForAuthority_whenAuthorityMatchedAndNoOtherAction() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String entityId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId)
        .action(MATCH, MARC_AUTHORITY).entity(entityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, AUTHORITY).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return authority discarded when error on match")
  @Test
  void shouldReturnAuthorityDiscarded_whenErrorOnMatch() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).action(MATCH, MARC_AUTHORITY).title(recordTitle).failed("errorMsg").build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordType", is(MARC_AUTHORITY.value()))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].relatedAuthorityInfo.error", is(notNullValue()))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return holdings title with holdings hrid")
  @Test
  void shouldReturnHoldingsTitleWithHoldingsHrid() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).created(MARC_HOLDINGS).build(),
      journalRecord(jobId, sourceRecordId).created(HOLDINGS).entity(null, "ho00000000001").build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is("Holdings ho00000000001"))
      .body("entries[0].relatedHoldingsInfo[0].hrid", is("ho00000000001"))
      .body("entries[0].sourceRecordType", is(MARC_HOLDINGS.value()));
  }

  @DisplayName("should return authority created")
  @Test
  void shouldReturnAuthorityCreated() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String entityId = UUID.randomUUID().toString();

    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).created(MARC_AUTHORITY).entity(entityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(AUTHORITY).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].sourceRecordId", is(entityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.CREATED.value()));
  }

  //Profile: Default - Create SRS MARC Authority
  @DisplayName("should return authority titles")
  @Test
  void shouldReturnAuthorityTitles() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String marcAuthEntityId = UUID.randomUUID().toString();
    String authEntityId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId).created(MARC_AUTHORITY).entity(marcAuthEntityId, null).build(),
      journalRecord(jobId, sourceRecordId)
        .created(MARC_AUTHORITY).entity(marcAuthEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).created(AUTHORITY).entity(authEntityId, null).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].sourceRecordId", is(marcAuthEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.CREATED.value()));
  }

  //MODSOURMAN-1385: 'No action' records do not display title
  //Profile: Match: no action; non-match: Default - Create SRS MARC Authority
  //Case: matched
  @DisplayName("should return authority title for discarded")
  @Test
  void shouldReturnAuthorityTitleForDiscarded() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, MARC_AUTHORITY).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, AUTHORITY).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  //Profile: Match: no action; non-match: Default - Create SRS MARC Authority
  //Case: matched with error
  @DisplayName("should return authority title for matched with error")
  @Test
  void shouldReturnAuthorityTitleForMatchedWithError() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String errorMessage =
      "org.folio.services.exceptions.DuplicateRecordException: Incoming file may contain duplicates";

    save(
      journalRecord(jobId, sourceRecordId)
        .action(MATCH, MARC_AUTHORITY).title(recordTitle).failed(errorMessage).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, AUTHORITY).failed(errorMessage).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].error", is(errorMessage))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedAuthorityInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedAuthorityInfo.error", is(errorMessage));
  }

  //MODSOURMAN-1385: 'No action' records do not display title
  //Profile: Match: no action; non-match: Default - Create instance
  //Case: matched
  @DisplayName("should return marc bib title for matched without action")
  @Test
  void shouldReturnMarcBibTitleForMatchedWithoutAction() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";

    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, MARC_BIBLIOGRAPHIC).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).action(MATCH, INSTANCE).title(recordTitle).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return marc bib updated by job and record ids record processing log DTO collection")
  @Test
  void shouldReturnMarcBibUpdatedByJobAndRecordIdsRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).build(),
      journalRecord(jobId, sourceRecordId).updated(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].sourceRecordActionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return not empty marc bib error when marc bib failed record processing log DTO collection")
  @Test
  void shouldReturnNotEmptyMarcBibError_whenMarcBibFailedRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String recordTitle = "test title";
    String marcBibEntityId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId)
        .created(MARC_BIBLIOGRAPHIC).entity(marcBibEntityId, null).title(recordTitle).failed("MarcBib error msg")
        .build());

    // when & then
    getEntries(jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(marcBibEntityId))
      .body("entries[0].incomingRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(recordTitle))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].error", is("MarcBib error msg"));
  }

  private void saveUpdatedAndFailedToMatchAuthority(String jobId, String sourceRecordId1, String sourceRecordId2,
                                                    String marcAuthorityId, String recordTitle, String errorMessage) {
    String authorityId = UUID.randomUUID().toString();
    save(
      journalRecord(jobId, sourceRecordId1).action(PARSE, null).order(1).build(),
      journalRecord(jobId, sourceRecordId2).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId1)
        .updated(MARC_AUTHORITY).entity(marcAuthorityId, null).title(recordTitle).order(1).build(),
      journalRecord(jobId, sourceRecordId1)
        .updated(AUTHORITY).entity(authorityId, null).title(recordTitle).order(1).build(),
      journalRecord(jobId, sourceRecordId2)
        .action(MATCH, MARC_AUTHORITY).title(recordTitle).failed(errorMessage).build(),
      journalRecord(jobId, sourceRecordId2).action(MATCH, AUTHORITY).title(recordTitle).failed(errorMessage).build());
  }
}
