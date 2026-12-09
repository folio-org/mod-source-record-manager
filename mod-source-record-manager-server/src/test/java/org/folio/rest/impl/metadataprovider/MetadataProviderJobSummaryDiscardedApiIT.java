package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MODIFY;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.is;

import java.util.UUID;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.support.JournalRecordBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of the job summary of discarded and failed entities.
 */
class MetadataProviderJobSummaryDiscardedApiIT extends MetadataProviderJobApiBase {

  @DisplayName("should return discarded instance when instance did not match")
  @Test
  void shouldReturnDiscardedInstance_whenInstanceDidNotMatch() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).build(),
      journalRecord(jobExecutionId, sourceId).action(NON_MATCH, INSTANCE).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("instanceSummary", 0, 0, 1, 0))
      .spec(absent("holdingSummary", "itemSummary", "authoritySummary", "orderSummary", "invoiceSummary"))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return instance discarded with errors when instance creation failed")
  @Test
  void shouldReturnInstanceDiscardedWithErrors_whenInstanceCreationFailed() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).build(),
      journalRecord(jobExecutionId, sourceId).created(INSTANCE).failed("error msg").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("instanceSummary", 0, 0, 1, 1))
      .body("totalErrors", is(1));
  }

  @DisplayName("should return discarded for marc bib and instance when marc bib matched and no other action")
  @Test
  void shouldReturnDiscardedForMarcBibAndInstance_whenMarcBibMatchedAndNoOtherAction() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(MATCH, MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).action(MATCH, INSTANCE).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 0, 1, 0))
      .spec(counts("instanceSummary", 0, 0, 1, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return discarded for holdings when holdings matched and no other action")
  @Test
  void shouldReturnDiscardedForHoldings_whenHoldingsMatchedAndNoOtherAction() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(PARSE, null).build(),
      journalRecord(jobExecutionId, sourceId).action(MATCH, HOLDINGS).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("holdingSummary", 0, 0, 1, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return discarded for item when item matched and no other action")
  @Test
  void shouldReturnDiscardedForItem_whenItemMatchedAndNoOtherAction() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(PARSE, null).build(),
      journalRecord(jobExecutionId, sourceId).action(MATCH, ITEM).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("itemSummary", 0, 0, 1, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return discarded for authority when authority matched and no other action")
  @Test
  void shouldReturnDiscardedForAuthority_whenAuthorityMatchedAndNoOtherAction() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(PARSE, null).build(),
      journalRecord(jobExecutionId, sourceId).action(MATCH, MARC_AUTHORITY).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).action(MATCH, AUTHORITY).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("authoritySummary", 0, 0, 1, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should not return discarded for marc bib and instance when holdings created on match by instance")
  @Test
  void shouldNotReturnDiscardedForMarcBibAndInstance_whenHoldingsCreatedOnMatchByInstance() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(MATCH, MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).action(MATCH, INSTANCE).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(HOLDINGS).entity(UUID.randomUUID()
        .toString(), "holdingsHrid").title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(noCounts("sourceRecordSummary"))
      .spec(noCounts("instanceSummary"))
      .spec(counts("holdingSummary", 1, 0, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return discarded for authority when authority matched with error and other authority updated")
  @Test
  void shouldReturnDiscardedForAuthority_whenAuthorityMatchedWithErrorAndOtherAuthorityUpdated() {
    // given
    var jobExecutionId = postJobId();
    var updatedSourceId = UUID.randomUUID().toString();
    var failedSourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, updatedSourceId).action(PARSE, null).order(1).build(),
      journalRecord(jobExecutionId, failedSourceId).action(PARSE, null).build(),
      journalRecord(jobExecutionId, updatedSourceId).updated(MARC_AUTHORITY).entity(UUID.randomUUID()
        .toString(), null).title("test title").order(1).build(),
      journalRecord(jobExecutionId, updatedSourceId).updated(AUTHORITY).entity(UUID.randomUUID()
        .toString(), null).title("test title").order(1).build(),
      journalRecord(jobExecutionId, failedSourceId).action(MATCH, MARC_AUTHORITY)
        .failed("error message").title("test title").build(),
      journalRecord(jobExecutionId, failedSourceId).action(MATCH, AUTHORITY).failed("error message")
        .title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 1, 1, 1))
      .spec(counts("authoritySummary", 0, 1, 1, 1))
      .body("totalErrors", is(1));
  }

  @DisplayName("should not return discarded for holdings when item created on match by holdings")
  @Test
  void shouldNotReturnDiscardedForHoldings_whenItemCreatedOnMatchByHoldings() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(PARSE, null).build(),
      journalRecord(jobExecutionId, sourceId).action(MATCH, HOLDINGS).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(ITEM).entity(UUID.randomUUID()
        .toString(), "itemHrid").title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(noCounts("holdingSummary"))
      .spec(counts("itemSummary", 1, 0, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return multiple discarded marc bib")
  @Test
  void shouldReturnMultipleDiscardedMarcBib() {
    // given
    var jobExecutionId = postJobId();
    saveJournalRecords(
      journalRecord(jobExecutionId, UUID.randomUUID().toString()).created(MARC_BIBLIOGRAPHIC)
        .failed("error").title("test title").build(),
      journalRecord(jobExecutionId, UUID.randomUUID().toString()).created(MARC_BIBLIOGRAPHIC)
        .failed("error").title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 0, 2, 2))
      .body("totalErrors", is(2));
  }

  @DisplayName("should return multiple error instances")
  @Test
  void shouldReturnMultipleErrorInstances() {
    // given
    var jobExecutionId = postJobId();
    saveJournalRecords(forThreeSources(sourceId -> Stream.of(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC),
      journalRecord(jobExecutionId, sourceId).created(INSTANCE).failed("error"))));

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 3, 0, 0, 0))
      .spec(counts("instanceSummary", 0, 0, 3, 3))
      .body("totalErrors", is(3));
  }

  @DisplayName("should return multiple error holdings")
  @Test
  void shouldReturnMultipleErrorHoldings() {
    // given
    var jobExecutionId = postJobId();
    saveJournalRecords(forThreeSources(sourceId -> Stream.of(
      createdWithEntity(jobExecutionId, sourceId, MARC_BIBLIOGRAPHIC),
      createdWithEntity(jobExecutionId, sourceId, INSTANCE),
      journalRecord(jobExecutionId, sourceId).created(HOLDINGS).failed("error"))));

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 3, 0, 0, 0))
      .spec(counts("instanceSummary", 3, 0, 0, 0))
      .spec(counts("holdingSummary", 0, 0, 3, 3))
      .body("totalErrors", is(3));
  }

  @DisplayName("should return multiple error items")
  @Test
  void shouldReturnMultipleErrorItems() {
    // given
    var jobExecutionId = postJobId();
    saveJournalRecords(forThreeSources(sourceId -> Stream.of(
      createdWithEntity(jobExecutionId, sourceId, MARC_BIBLIOGRAPHIC),
      createdWithEntity(jobExecutionId, sourceId, INSTANCE),
      createdWithEntity(jobExecutionId, sourceId, HOLDINGS),
      journalRecord(jobExecutionId, sourceId).created(ITEM).failed("error"))));

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 3, 0, 0, 0))
      .spec(counts("instanceSummary", 3, 0, 0, 0))
      .spec(counts("holdingSummary", 3, 0, 0, 0))
      .spec(counts("itemSummary", 0, 0, 3, 3))
      .body("totalErrors", is(3));
  }

  @DisplayName("should return multiple discarded holdings")
  @Test
  void shouldReturnMultipleDiscardedHoldings() {
    // given
    var jobExecutionId = postJobId();
    saveJournalRecords(inSourceRecordOrder(forThreeSources(sourceId -> Stream.of(
      updatedWithEntity(jobExecutionId, sourceId, MARC_BIBLIOGRAPHIC),
      updatedWithEntity(jobExecutionId, sourceId, INSTANCE),
      journalRecord(jobExecutionId, sourceId).action(NON_MATCH, HOLDINGS)))));

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 3, 0, 0))
      .spec(counts("instanceSummary", 0, 3, 0, 0))
      .spec(counts("holdingSummary", 0, 0, 3, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return multiple discarded holdings and items")
  @Test
  void shouldReturnMultipleDiscardedHoldingsAndItems() {
    // given
    var jobExecutionId = postJobId();
    saveJournalRecords(inSourceRecordOrder(forThreeSources(sourceId -> Stream.of(
      updatedWithEntity(jobExecutionId, sourceId, MARC_BIBLIOGRAPHIC),
      updatedWithEntity(jobExecutionId, sourceId, INSTANCE),
      journalRecord(jobExecutionId, sourceId).action(NON_MATCH, HOLDINGS),
      journalRecord(jobExecutionId, sourceId).action(NON_MATCH, ITEM)))));

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 3, 0, 0))
      .spec(counts("instanceSummary", 0, 3, 0, 0))
      .spec(counts("holdingSummary", 0, 0, 3, 0))
      .spec(counts("itemSummary", 0, 0, 3, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return discarded marc bib and instance")
  @Test
  void shouldReturnDiscardedMarcBibAndInstance() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(PARSE, null).build(),
      journalRecord(jobExecutionId, sourceId).action(MODIFY, MARC_BIBLIOGRAPHIC).title("title").build(),
      journalRecord(jobExecutionId, sourceId).action(NON_MATCH, INSTANCE).title("title").build(),
      journalRecord(jobExecutionId, sourceId).action(NON_MATCH, MARC_BIBLIOGRAPHIC).title("title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 0, 1, 0))
      .spec(counts("instanceSummary", 0, 0, 1, 0))
      .body("totalErrors", is(0));
  }

  private static JournalRecordBuilder createdWithEntity(String jobExecutionId, String sourceId,
                                                        JournalRecord.EntityType entityType) {
    return journalRecord(jobExecutionId, sourceId).created(entityType).entity(UUID.randomUUID().toString(), null);
  }

  private static JournalRecordBuilder updatedWithEntity(String jobExecutionId, String sourceId,
                                                        JournalRecord.EntityType entityType) {
    return journalRecord(jobExecutionId, sourceId).updated(entityType).entity(UUID.randomUUID().toString(), null);
  }

  private static JournalRecord[] forThreeSources(Function<String, Stream<JournalRecordBuilder>> recordsOfSource) {
    return Stream.generate(() -> UUID.randomUUID().toString())
      .limit(3)
      .flatMap(recordsOfSource)
      .map(JournalRecordBuilder::build)
      .toArray(JournalRecord[]::new);
  }

  /**
   * Numbers the records from 1 in the order they are given.
   */
  private static JournalRecord[] inSourceRecordOrder(JournalRecord[] records) {
    IntStream.range(0, records.length).forEach(i -> records[i].setSourceRecordOrder(i + 1));
    return records;
  }
}
