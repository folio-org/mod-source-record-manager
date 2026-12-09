package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.DELETE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MODIFY;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.EDIFACT;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INVOICE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.PO_LINE;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.is;

import java.util.UUID;
import java.util.stream.IntStream;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of the job summary of created, updated and deleted entities.
 */
class MetadataProviderJobSummaryApiIT extends MetadataProviderJobApiBase {

  private static final String VENDOR_NO = "0704159";
  private static final String LINE_TITLE = "Some description";

  @DisplayName("should return created record instance holding item summary")
  @Test
  void shouldReturnCreatedRecordInstanceHoldingItemSummary() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(INSTANCE).entity(UUID.randomUUID()
        .toString(), null).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(HOLDINGS).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(ITEM).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .body("jobExecutionId", is(jobExecutionId))
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("instanceSummary", 1, 0, 0, 0))
      .spec(counts("holdingSummary", 1, 0, 0, 0))
      .spec(counts("itemSummary", 1, 0, 0, 0))
      .spec(absent("authoritySummary", "orderSummary", "invoiceSummary"))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return deleted authority summary")
  @Test
  void shouldReturnDeletedAuthoritySummary() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(DELETE, MARC_AUTHORITY).entity(UUID.randomUUID()
        .toString(), null).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).action(DELETE, AUTHORITY).entity(UUID.randomUUID()
        .toString(), null).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .body("jobExecutionId", is(jobExecutionId))
      .body("sourceRecordSummary.totalDeletedEntities", is(1))
      .spec(counts("sourceRecordSummary", 0, 0, 0, 0))
      .body("authoritySummary.totalDeletedEntities", is(1))
      .spec(counts("authoritySummary", 0, 0, 0, 0))
      .spec(absent("instanceSummary", "holdingSummary", "itemSummary"))
      .body("totalErrors", is(0));
  }

  @DisplayName("should report failed authority deletion as discarded in summary")
  @Test
  void shouldReportFailedAuthorityDeletionAsDiscardedInSummary() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    var errorMessage = "Error while deleting MARC record, record is not found";
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).action(DELETE, MARC_AUTHORITY).failed(errorMessage)
        .title("test title").build(),
      journalRecord(jobExecutionId, sourceId).action(DELETE, AUTHORITY).failed(errorMessage).title("test title")
        .build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .body("jobExecutionId", is(jobExecutionId))
      .body("sourceRecordSummary.totalDeletedEntities", is(0))
      .body("sourceRecordSummary.totalDiscardedEntities", is(1))
      .body("sourceRecordSummary.totalErrors", is(1))
      .body("authoritySummary.totalDeletedEntities", is(0))
      .body("authoritySummary.totalDiscardedEntities", is(1))
      .body("authoritySummary.totalErrors", is(1))
      .body("totalErrors", is(1));
  }

  @DisplayName("should return created record order summary")
  @Test
  void shouldReturnCreatedRecordOrderSummary() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(PO_LINE).entity(UUID.randomUUID()
        .toString(), null).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(PO_LINE).entity(UUID.randomUUID()
        .toString(), null).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .body("jobExecutionId", is(jobExecutionId))
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("orderSummary", 1, 0, 0, 0))
      .spec(absent("authoritySummary", "holdingSummary", "itemSummary", "instanceSummary", "invoiceSummary"))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return discarded entity order summary")
  @Test
  void shouldReturnDiscardedEntityOrderSummary() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    var errorMessage = "Error during creating";
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(PO_LINE).failed(errorMessage).entity(UUID
        .randomUUID().toString(), null).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).created(PO_LINE).failed(errorMessage).entity(UUID
        .randomUUID().toString(), null).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .body("jobExecutionId", is(jobExecutionId))
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("orderSummary", 0, 0, 1, 1))
      .spec(absent("authoritySummary", "holdingSummary", "itemSummary", "instanceSummary", "invoiceSummary"))
      .body("totalErrors", is(1));
  }

  @DisplayName("should return only1 updated instance when several actions were done for the same instance entity")
  @Test
  void shouldReturnOnly1UpdatedInstance_whenSeveralActionsWereDoneForTheSameInstanceEntity() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    var instanceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).updated(INSTANCE).entity(instanceId, null).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).updated(INSTANCE).entity(instanceId, null).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .body("jobExecutionId", is(jobExecutionId))
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("instanceSummary", 0, 1, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return updated source record summary when record was updated")
  @Test
  void shouldReturnUpdatedSourceRecordSummary_whenRecordWasUpdated() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).updated(MARC_BIBLIOGRAPHIC).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return eight updated source record summary when record was updated")
  @Test
  void shouldReturnEightUpdatedSourceRecordSummary_whenRecordWasUpdated() {
    // given
    var jobExecutionId = postJobId();
    saveJournalRecords(IntStream.range(0, 8)
      .mapToObj(i -> journalRecord(jobExecutionId, UUID.randomUUID().toString())
        .updated(MARC_BIBLIOGRAPHIC)
        .entity(UUID.randomUUID().toString(), null)
        .order(i)
        .build())
      .toArray(JournalRecord[]::new));

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 8, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should not return updated source record summary when record was modified")
  @Test
  void shouldNotReturnUpdatedSourceRecordSummary_whenRecordWasModified() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).action(MODIFY, MARC_BIBLIOGRAPHIC).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return created instance when instance created in non match section")
  @Test
  void shouldReturnCreatedInstance_whenInstanceCreatedInNonMatchSection() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_BIBLIOGRAPHIC).entity(UUID.randomUUID()
        .toString(), null).title("title").build(),
      journalRecord(jobExecutionId, sourceId).action(NON_MATCH, INSTANCE).build(),
      journalRecord(jobExecutionId, sourceId).created(INSTANCE).entity(UUID.randomUUID()
        .toString(), null).title("title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("instanceSummary", 1, 0, 0, 0))
      .spec(absent("holdingSummary", "itemSummary", "authoritySummary", "orderSummary", "invoiceSummary"))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return authority summary when authority was created")
  @Test
  void shouldReturnAuthoritySummary_whenAuthorityWasCreated() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(MARC_AUTHORITY).build(),
      journalRecord(jobExecutionId, sourceId).created(AUTHORITY).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .body("jobExecutionId", is(jobExecutionId))
      .spec(counts("sourceRecordSummary", 1, 0, 0, 0))
      .spec(counts("authoritySummary", 1, 0, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return invoice summary when invoice was created")
  @Test
  void shouldReturnInvoiceSummary_whenInvoiceWasCreated() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(EDIFACT).build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).entity(null, VENDOR_NO).title("INVOICE").build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).entity(null, VENDOR_NO + "-1")
        .title(LINE_TITLE).order(1).build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).entity(null, VENDOR_NO + "-2")
        .title(LINE_TITLE).order(2).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("invoiceSummary", 1, 0, 0, 0))
      .body("totalErrors", is(0))
      .spec(absent("instanceSummary", "holdingSummary", "itemSummary", "authoritySummary", "orderSummary"));
  }

  @DisplayName("should return invoice summary with errors when invoice creation failed")
  @Test
  void shouldReturnInvoiceSummaryWithErrors_whenInvoiceCreationFailed() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(EDIFACT).build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).failed("error msg")
        .entity(null, VENDOR_NO).title("INVOICE").build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).failed("error msg")
        .entity(null, VENDOR_NO + "-1").title(LINE_TITLE).order(1).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("invoiceSummary", 0, 0, 1, 1))
      .body("totalErrors", is(1));
  }

  @DisplayName("should return invoice summary with errors when any invoice line creation failed")
  @Test
  void shouldReturnInvoiceSummaryWithErrors_whenAnyInvoiceLineCreationFailed() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(EDIFACT).build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).entity(null, VENDOR_NO).title("INVOICE").build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).entity(null, VENDOR_NO + "-1")
        .title(LINE_TITLE).order(1).build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).failed("error msg")
        .entity(null, VENDOR_NO + "-2").title(LINE_TITLE).order(2).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("invoiceSummary", 1, 0, 1, 1))
      .body("totalErrors", is(1));
  }

  @DisplayName("should return one invoice error when all invoice lines creation failed")
  @Test
  void shouldReturnOneInvoiceError_whenAllInvoiceLinesCreationFailed() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).created(EDIFACT).build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).entity(null, VENDOR_NO).title("INVOICE").build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).failed("error msg")
        .entity(null, VENDOR_NO + "-1").title(LINE_TITLE).order(1).build(),
      journalRecord(jobExecutionId, sourceId).created(INVOICE).failed("error msg")
        .entity(null, VENDOR_NO + "-2").title(LINE_TITLE).order(2).build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("invoiceSummary", 1, 0, 1, 1))
      .body("totalErrors", is(1));
  }

  @DisplayName("should return one updated source record when record was modified and updated")
  @Test
  void shouldReturnOneUpdatedSourceRecord_whenRecordWasModifiedAndUpdated() {
    // given
    var jobExecutionId = postJobId();
    var sourceId = UUID.randomUUID().toString();
    saveJournalRecords(
      journalRecord(jobExecutionId, sourceId).updated(MARC_BIBLIOGRAPHIC).title("test title").build(),
      journalRecord(jobExecutionId, sourceId).action(MODIFY, MARC_BIBLIOGRAPHIC).title("test title").build());

    // when
    var response = getSummary(jobExecutionId);

    // then
    response
      .spec(counts("sourceRecordSummary", 0, 1, 0, 0))
      .body("totalErrors", is(0));
  }

  @DisplayName("should return not found when has no job execution")
  @Test
  void shouldReturnNotFound_whenHasNoJobExecution() {
    // when & then
    given()
      .when()
      .get("/metadata-provider/jobSummary/" + UUID.randomUUID())
      .then()
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }
}
