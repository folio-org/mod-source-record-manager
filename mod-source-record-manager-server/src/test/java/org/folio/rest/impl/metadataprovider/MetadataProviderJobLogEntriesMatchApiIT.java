package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MODIFY;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;

import io.restassured.response.ValidatableResponse;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MetadataProviderJobLogEntriesMatchApiIT extends AbstractJobLogEntriesApi {

  @DisplayName("should return incoming record data when marc bib was not matched")
  @Test
  void shouldReturnIncomingRecordData_whenMarcBibWasNotMatched() {
    // given
    save(parsed(), nonMatched(MARC_BIBLIOGRAPHIC));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordOrder", is("0"))
      .body("error", emptyOrNullString());
  }

  @DisplayName("should return discarded for marc bib and instance when marc bib matched and no other action")
  @Test
  void shouldReturnDiscardedForMarcBibAndInstance_whenMarcBibMatchedAndNoOtherAction() {
    // given
    save(parsed(), matched(MARC_BIBLIOGRAPHIC), matched(INSTANCE));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return discarded for marc bib and instance when marc bib not matched")
  @Test
  void shouldReturnDiscardedForMarcBibAndInstance_whenMarcBibNotMatched() {
    // given
    save(parsed(), nonMatched(MARC_BIBLIOGRAPHIC), nonMatched(INSTANCE));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return discarded for authority when authority matched with error and other authority updated")
  @Test
  void shouldReturnDiscardedForAuthority_whenAuthorityMatchedWithErrorAndOtherAuthorityUpdated() {
    // given
    var updatedRecordId = randomId();
    var errorMessage = "error message";
    save(
      journalRecord(jobId, updatedRecordId).action(PARSE, null).order(1).build(),
      parsed(),
      journalRecord(jobId, updatedRecordId).updated(MARC_AUTHORITY).entity(randomId(), null).title(TITLE).order(1)
        .build(),
      journalRecord(jobId, updatedRecordId).updated(AUTHORITY).entity(randomId(), null).title(TITLE).order(1)
        .build(),
      entry().action(MATCH, MARC_AUTHORITY).title(TITLE).failed(errorMessage).build(),
      entry().action(MATCH, AUTHORITY).title(TITLE).failed(errorMessage).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("error", is(errorMessage))
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("relatedAuthorityInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("relatedAuthorityInfo.error", is(errorMessage));
  }

  @DisplayName("should return discarded for holdings when holdings matched and no other action")
  @Test
  void shouldReturnDiscardedForHoldings_whenHoldingsMatchedAndNoOtherAction() {
    // given
    save(parsed(), matched(HOLDINGS));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(emptyOrNullString()))
      .body("relatedHoldingsInfo.size()", is(1))
      .body("relatedHoldingsInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return discarded for item when item matched and no other action")
  @Test
  void shouldReturnDiscardedForItem_whenItemMatchedAndNoOtherAction() {
    // given
    save(parsed(), matched(ITEM));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(emptyOrNullString()))
      .body("relatedItemInfo.size()", is(1))
      .body("relatedItemInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return discarded for authority when authority matched and no other action")
  @Test
  void shouldReturnDiscardedForAuthority_whenAuthorityMatchedAndNoOtherAction() {
    // given
    save(parsed(), matched(MARC_AUTHORITY), matched(AUTHORITY));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("relatedAuthorityInfo.actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should return instance created when instance non match and created")
  @Test
  void shouldReturnInstanceCreated_whenInstanceNonMatchAndCreated() {
    // given
    var marcBibId = randomId();
    save(
      parsed(),
      nonMatched(INSTANCE),
      nonMatched(MARC_BIBLIOGRAPHIC),
      entry().created(MARC_BIBLIOGRAPHIC).entity(marcBibId, null).title(TITLE).build(),
      entry().created(INSTANCE).entity(randomId(), null).title(TITLE).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("sourceRecordId", is(marcBibId))
      .body("relatedInstanceInfo.actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return holdings discarded when instance updated and holdings not matched")
  @Test
  void shouldReturnHoldingsDiscarded_whenInstanceUpdatedAndHoldingsNotMatched() {
    // given
    var marcBibId = randomId();
    save(
      parsed(),
      matched(INSTANCE),
      matched(MARC_BIBLIOGRAPHIC),
      entry().updated(MARC_BIBLIOGRAPHIC).entity(marcBibId, null).title(TITLE).build(),
      entry().updated(INSTANCE).entity(randomId(), null).title(TITLE).build(),
      nonMatched(HOLDINGS));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.UPDATED.value()))
      .body("sourceRecordId", is(marcBibId))
      .body("relatedInstanceInfo.actionStatus", is(ActionStatus.UPDATED.value()))
      .body("relatedHoldingsInfo[0].actionStatus", is(ActionStatus.DISCARDED.value()));
  }

  @DisplayName("should not return discarded for marc bib and instance when holdings created on match by instance")
  @Test
  void shouldNotReturnDiscardedForMarcBibAndInstance_whenHoldingsCreatedOnMatchByInstance() {
    // given
    var holdingsId = randomId();
    var holdingsHrid = "holdingsHrid";
    save(
      parsed(),
      matched(MARC_BIBLIOGRAPHIC),
      matched(INSTANCE),
      entry().created(HOLDINGS).entity(holdingsId, holdingsHrid).title(TITLE).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertNoDiscardedEntry(response);
    response
      .body("relatedHoldingsInfo.size()", is(1))
      .body("relatedHoldingsInfo[0].id", is(holdingsId))
      .body("relatedHoldingsInfo[0].hrid", is(holdingsHrid))
      .body("relatedHoldingsInfo[0].actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should not return discarded for holdings when item created on match by holdings")
  @Test
  void shouldNotReturnDiscardedForHoldings_whenItemCreatedOnMatchByHoldings() {
    // given
    var itemId = randomId();
    var itemHrid = "itemHrid";
    save(
      parsed(),
      matched(HOLDINGS),
      entry().created(ITEM).entity(itemId, itemHrid).title(TITLE).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertNoDiscardedEntry(response);
    response
      .body("relatedHoldingsInfo.size()", is(0))
      .body("relatedItemInfo.size()", is(1))
      .body("relatedItemInfo[0].id", is(itemId))
      .body("relatedItemInfo[0].hrid", is(itemHrid))
      .body("relatedItemInfo[0].actionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return discarded source marc and instance when source marc modified and non matched")
  @Test
  void shouldReturnDiscardedSourceMarcAndInstance_whenSourceMarcModifiedAndNonMatched() {
    // given
    save(
      parsed(),
      entry().action(MODIFY, MARC_BIBLIOGRAPHIC).title(TITLE).build(),
      nonMatched(INSTANCE),
      nonMatched(MARC_BIBLIOGRAPHIC));

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("error", emptyOrNullString())
      .body("sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()))
      .body("relatedInstanceInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("relatedInstanceInfo.error", emptyOrNullString());
  }

  private static void assertNoDiscardedEntry(ValidatableResponse response) {
    response
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("error", emptyOrNullString())
      .body("sourceRecordActionStatus", emptyOrNullString())
      .body("relatedInstanceInfo.actionStatus", emptyOrNullString())
      .body("relatedInstanceInfo.error", emptyOrNullString());
  }
}
