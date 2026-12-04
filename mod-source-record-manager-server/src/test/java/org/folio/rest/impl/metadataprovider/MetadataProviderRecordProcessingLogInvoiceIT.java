package org.folio.rest.impl.metadataprovider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.EDIFACT;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INVOICE;
import static org.folio.support.JournalRecordBuilder.journalRecord;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

import io.restassured.response.ValidatableResponse;
import java.util.List;
import java.util.UUID;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.RecordProcessingLogDto;
import org.folio.rest.jaxrs.model.RecordProcessingLogDtoCollection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Job log entries of invoices and invoice lines.
 */
class MetadataProviderRecordProcessingLogInvoiceIT extends MetadataProviderRecordProcessingLogTestBase {

  @DisplayName("should return data for invoice lines record processing log DTO collection")
  @Test
  void shouldReturnDataForInvoiceLinesRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String invoiceId = "aa67ab97-ec97-4145-beb8-0572dd60dd87";
    String invoiceHrid = "228D126";
    String invoiceVendorNumber = "0704159";
    String invoiceLineId1 = UUID.randomUUID().toString();
    String invoiceLineId2 = UUID.randomUUID().toString();
    String invoiceLineDescription = "Some description";

    saveInvoiceWithTwoLines(jobId, sourceRecordId, invoiceId, invoiceLineId1, invoiceLineId2);

    // when & then
    var entries = getEntries(jobId, 2);

    assertInvoiceLine(entries, 0, jobId, sourceRecordId, invoiceLineDescription + "1", "0704159-1");
    assertInvoice(entries, 0, invoiceId, invoiceHrid);
    assertOnlyInvoiceLine(entries, 0, invoiceLineId1);

    assertInvoiceLine(entries, 1, jobId, sourceRecordId, invoiceLineDescription + "2", "0704159-2");
    assertInvoice(entries, 1, invoiceId, invoiceHrid);
    assertOnlyInvoiceLine(entries, 1, invoiceLineId2);
  }

  @DisplayName("should return invoice line info with error record processing log DTO collection")
  @Test
  void shouldReturnInvoiceLineInfoWithErrorRecordProcessingLogDtoCollection() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String invoiceId = UUID.randomUUID().toString();
    String invoiceHrid = "228D126";
    String invoiceVendorNumber = "0704159";
    String invoiceLineId1 = UUID.randomUUID().toString();
    String invoiceLineDescription = "Some description";
    String errorMsg = "error-msg";

    saveInvoiceWithCreatedAndFailedLine(jobId, sourceRecordId, invoiceId, invoiceLineId1, errorMsg);

    // when & then
    var entries = getEntries(jobId, 2);

    assertInvoiceLine(entries, 0, jobId, sourceRecordId, invoiceLineDescription + "1", invoiceVendorNumber + "-1");
    assertInvoice(entries, 0, invoiceId, invoiceHrid);
    entries
      .body("entries[0].relatedInvoiceLineInfo.id", is(invoiceLineId1))
      .body("entries[0].relatedInvoiceLineInfo.error", emptyOrNullString());

    assertInvoiceLine(entries, 1, jobId, sourceRecordId, invoiceLineDescription + "2", invoiceVendorNumber + "-2");
    assertInvoice(entries, 1, invoiceId, invoiceHrid);
    entries
      .body("entries[1].relatedInvoiceLineInfo.id", emptyOrNullString())
      .body("entries[1].relatedInvoiceLineInfo.error", is(errorMsg));
  }

  @DisplayName("should return data for invoice lines with alphanumeric vendor invoice number")
  @Test
  void shouldReturnDataForInvoiceLinesWithAlphanumericVendorInvoiceNumber() {
    // Vendor invoice numbers are not guaranteed to be purely numeric (e.g. "M31001419"), unlike the invoice line
    // number suffix. The get_job_log_entries() function must not fail to cast such a value while building the
    // sort key for the default sortBy=source_record_order, but should fall back to using source_record_order.

    // given
    var jobId = createJobExecutionId();
    String invoiceVendorNumber = "M31001419";
    String invoiceLineId1 = UUID.randomUUID().toString();
    String invoiceLineId2 = UUID.randomUUID().toString();
    String invoiceLineDescription = "Some description";

    saveInvoiceWithAlphanumericLines(jobId, invoiceVendorNumber, invoiceLineId1, invoiceLineId2);

    // when & then
    getEntries(jobId, 2)
      .body("entries[0].sourceRecordTitle", is(invoiceLineDescription + "1"))
      .body("entries[0].sourceRecordOrder", is(invoiceVendorNumber + "-1"))
      .body("entries[0].relatedInvoiceLineInfo.id", is(invoiceLineId1))
      .body("entries[0].relatedInvoiceLineInfo.fullInvoiceLineNumber", is(invoiceVendorNumber + "-1"))
      .body("entries[1].sourceRecordTitle", is(invoiceLineDescription + "2"))
      .body("entries[1].sourceRecordOrder", is(invoiceVendorNumber + "-2"))
      .body("entries[1].relatedInvoiceLineInfo.id", is(invoiceLineId2))
      .body("entries[1].relatedInvoiceLineInfo.fullInvoiceLineNumber", is(invoiceVendorNumber + "-2"));
  }

  @DisplayName("should sort invoice lines numerically with vendor invoice number exceeding integer range")
  @Test
  void shouldSortInvoiceLinesWithVendorInvoiceNumberExceedingIntegerRange() {
    // Numeric vendor invoice numbers may exceed the range of both integer and bigint. The get_job_log_entries()
    // function must not fail on them, and must still sort invoice lines numerically by their line number.

    // given
    var jobId = createJobExecutionId();
    String invoiceVendorNumber = "123456789012345678901234";
    String invoiceLineId1 = UUID.randomUUID().toString();
    String invoiceLineId2 = UUID.randomUUID().toString();
    String sourceRecordId = UUID.randomUUID().toString();

    save(
      journalRecord(jobId, sourceRecordId).created(EDIFACT).build(),
      journalRecord(jobId, sourceRecordId).created(INVOICE).entity(UUID.randomUUID().toString(), "228D126")
        .title("INVOICE").build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(invoiceLineId2, invoiceVendorNumber + "-10").title("Some description10")
        .order(20).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(invoiceLineId1, invoiceVendorNumber + "-2").title("Some description2")
        .order(12).build());

    // when & then
    getEntries(jobId, 2)
      .body("entries[0].relatedInvoiceLineInfo.id", is(invoiceLineId1))
      .body("entries[0].relatedInvoiceLineInfo.fullInvoiceLineNumber", is(invoiceVendorNumber + "-2"))
      .body("entries[1].relatedInvoiceLineInfo.id", is(invoiceLineId2))
      .body("entries[1].relatedInvoiceLineInfo.fullInvoiceLineNumber", is(invoiceVendorNumber + "-10"));
  }

  @DisplayName("should return not empty list with invoices lines")
  @Test
  void shouldReturnNotEmptyListWithInvoicesLines() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();

    String invoiceLineDescription = "Some description";
    String invoiceLineId = "0704159";

    var invoice = journalRecord(jobId, sourceRecordId)
      .created(INVOICE).entity(null, "228D126").title("INVOICE").build();
    var firstLine = invoiceLine(jobId, sourceRecordId, 1);
    var secondLine = invoiceLine(jobId, sourceRecordId, 2);
    var thirdLine = invoiceLine(jobId, sourceRecordId, 3);
    save(invoice, firstLine, secondLine, thirdLine);

    // when & then
    getEntries(jobId, 3)
      .body("entries*.jobExecutionId", everyItem(is(jobId)))
      .body("entries*.sourceRecordId", everyItem(is(sourceRecordId)))
      .body("entries[0].sourceRecordTitle", is(invoiceLineDescription + "1"))
      .body("entries[1].sourceRecordTitle", is(invoiceLineDescription + "2"))
      .body("entries[2].sourceRecordTitle", is(invoiceLineDescription + "3"))
      .body("entries[0].sourceRecordOrder", is(invoiceLineId + "-1"))
      .body("entries[1].sourceRecordOrder", is(invoiceLineId + "-2"))
      .body("entries[2].sourceRecordOrder", is(invoiceLineId + "-3"))
      .body("entries[0].invoiceLineJournalRecordId", is(firstLine.getId()))
      .body("entries[1].invoiceLineJournalRecordId", is(secondLine.getId()))
      .body("entries[2].invoiceLineJournalRecordId", is(thirdLine.getId()));
  }

  @DisplayName("should return not empty list with invoices lines that contains error")
  @Test
  void shouldReturnNotEmptyListWithInvoicesLinesThatContainsError() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String invoiceLineDescription = "Some description";
    String invoiceLineId = "0704159";
    var failedLine = invoiceLine(jobId, sourceRecordId, 3)
      .withActionStatus(JournalRecord.ActionStatus.ERROR).withError("Exception");
    save(
      journalRecord(jobId, sourceRecordId).created(INVOICE).entity(null, "228D126").title("INVOICE").build(),
      invoiceLine(jobId, sourceRecordId, 1),
      invoiceLine(jobId, sourceRecordId, 2),
      failedLine);

    // when & then
    List<RecordProcessingLogDto> recordProcessingLogDtos = getEntries(jobId, 3)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(sourceRecordId))
      .body("entries[0].sourceRecordTitle", is(invoiceLineDescription + "1"))
      .body("entries[0].sourceRecordOrder", is(invoiceLineId + "-1"))
      .body("entries[2].sourceRecordTitle", is(invoiceLineDescription + "3"))
      .body("entries[2].sourceRecordOrder", is(invoiceLineId + "-3"))
      .extract().body().as(RecordProcessingLogDtoCollection.class).getEntries();

    var failedEntry = recordProcessingLogDtos.get(2);
    assertThat(failedEntry.getRelatedInvoiceLineInfo().getError()).isEqualTo("Exception");
    assertThat(failedEntry.getRelatedInvoiceLineInfo().getActionStatus()).isEqualTo(ActionStatus.DISCARDED);
    assertThat(failedEntry.getRelatedInvoiceInfo().getActionStatus()).isEqualTo(ActionStatus.DISCARDED);
  }

  @DisplayName("should return only invoice lines with error when retrieve with errors only param")
  @Test
  void shouldReturnOnlyInvoiceLinesWithError_whenRetrieveWithErrorsOnlyParam() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String invoiceLineDescription = "Some description";
    String invoiceLineId = "246816";

    save(
      journalRecord(jobId, sourceRecordId).created(INVOICE).entity(null, "10001").title("INVOICE").build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(null, invoiceLineId + "-1").title(invoiceLineDescription + "1").order(1).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(null, invoiceLineId + "-2").title(invoiceLineDescription + "2").order(2).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(null, invoiceLineId + "-3").title(invoiceLineDescription + "3").order(3)
        .failed("Exception").build());

    // when & then
    List<RecordProcessingLogDto> jobLogEntries = getEntries(given().param("errorsOnly", true), jobId, 1)
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].sourceRecordId", is(sourceRecordId))
      .extract().body().as(RecordProcessingLogDtoCollection.class).getEntries();

    assertThat(jobLogEntries.getFirst().getRelatedInvoiceLineInfo().getError()).isEqualTo("Exception");
    assertThat(jobLogEntries.getFirst().getRelatedInvoiceInfo().getActionStatus()).isEqualTo(ActionStatus.DISCARDED);
  }

  @DisplayName(
    "should not return when retrieve from job which initialized by invoice using entity type param with value MARC")
  @Test
  void shouldNotReturn_whenRetrieveFromJobWhichInitializedByInvoiceUsingEntityTypeParamWithValueMarc() {
    // given
    var jobId = createJobExecutionId();
    String sourceRecordId = UUID.randomUUID().toString();
    String invoiceLineDescription = "Some description";
    String invoiceLineId = "246816";

    save(
      journalRecord(jobId, sourceRecordId).created(INVOICE).entity(null, "10001").title("INVOICE").build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(null, invoiceLineId + "-1").title(invoiceLineDescription + "1").order(1).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(null, invoiceLineId + "-2").title(invoiceLineDescription + "2").order(2).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(null, invoiceLineId + "-3").title(invoiceLineDescription + "3").order(3).build());

    // when & then
    getEntries(given().param("entityType", "INVOICE"), jobId, 3);

    getEntries(given().param("entityType", "MARC"), jobId, 0);
  }

  /**
   * Checks the values every invoice line entry has: it belongs to the job and the incoming record, carries its own
   * title and number, has no error of its own and refers to a journal record.
   */
  private void assertInvoiceLine(ValidatableResponse entries, int index, String jobId, String sourceRecordId,
                                 String title, String lineNumber) {
    var entry = "entries[" + index + "].";
    entries
      .body(entry + "jobExecutionId", is(jobId))
      .body(entry + "sourceRecordId", is(sourceRecordId))
      .body(entry + "sourceRecordTitle", is(title))
      .body(entry + "sourceRecordOrder", is(lineNumber))
      .body(entry + "error", emptyOrNullString())
      .body(entry + "relatedInvoiceLineInfo.fullInvoiceLineNumber", is(lineNumber))
      .body(entry + "invoiceLineJournalRecordId", notNullValue());
  }

  private void assertInvoice(ValidatableResponse entries, int index, String invoiceId, String invoiceHrid) {
    var info = "entries[" + index + "].relatedInvoiceInfo.";
    entries
      .body(info + "idList[0]", is(invoiceId))
      .body(info + "hridList[0]", is(invoiceHrid))
      .body(info + "error", emptyOrNullString());
  }

  private void saveInvoiceWithTwoLines(String jobId, String sourceRecordId, String invoiceId, String invoiceLineId1,
                                       String invoiceLineId2) {
    save(
      journalRecord(jobId, sourceRecordId).action(PARSE, null).build(),
      journalRecord(jobId, sourceRecordId).created(EDIFACT).build(),
      journalRecord(jobId, sourceRecordId).created(INVOICE).entity(invoiceId, "228D126").title("INVOICE").build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(invoiceLineId1, "0704159" + "-1").title("Some description" + "1")
        .order(1).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(invoiceLineId2, "0704159" + "-2").title("Some description" + "2")
        .order(2).build());
  }

  private static void assertOnlyInvoiceLine(ValidatableResponse entries, int index, String invoiceLineId) {
    var entry = "entries[%d].".formatted(index);
    entries
      .body(entry + "relatedInstanceInfo.idList", empty())
      .body(entry + "relatedInstanceInfo.hridList", empty())
      .body(entry + "relatedInstanceInfo.error", nullValue())
      .body(entry + "relatedHoldingsInfo", empty())
      .body(entry + "relatedItemInfo", empty())
      .body(entry + "relatedPoLineInfo.idList", empty())
      .body(entry + "relatedPoLineInfo.hridList", empty())
      .body(entry + "relatedPoLineInfo.error", emptyOrNullString())
      .body(entry + "relatedInvoiceLineInfo.id", is(invoiceLineId))
      .body(entry + "relatedInvoiceLineInfo.error", emptyOrNullString());
  }

  private void saveInvoiceWithCreatedAndFailedLine(String jobId, String sourceRecordId, String invoiceId,
                                                   String invoiceLineId1, String errorMsg) {
    save(
      journalRecord(jobId, sourceRecordId).created(EDIFACT).build(),
      journalRecord(jobId, sourceRecordId).created(INVOICE).entity(invoiceId, "228D126").title("INVOICE").build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(invoiceLineId1, "0704159" + "-1").title("Some description" + "1")
        .order(1).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(null, "0704159" + "-2").title("Some description" + "2").order(2)
        .failed(errorMsg).build());
  }

  private void saveInvoiceWithAlphanumericLines(String jobId, String vendorNumber, String lineId1, String lineId2) {
    String sourceRecordId = UUID.randomUUID().toString();
    String invoiceId = UUID.randomUUID().toString();
    save(
      journalRecord(jobId, sourceRecordId).created(EDIFACT).build(),
      journalRecord(jobId, sourceRecordId).created(INVOICE).entity(invoiceId, "228D126").title("INVOICE").build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(lineId1, vendorNumber + "-1").title("Some description" + "1")
        .order(1).build(),
      journalRecord(jobId, sourceRecordId)
        .created(INVOICE).entity(lineId2, vendorNumber + "-2").title("Some description" + "2")
        .order(2).build());
  }

  private static JournalRecord invoiceLine(String jobId, String sourceRecordId, int number) {
    return journalRecord(jobId, sourceRecordId)
      .created(INVOICE).entity(null, "0704159-" + number).title("Some description" + number).order(number).build();
  }
}
