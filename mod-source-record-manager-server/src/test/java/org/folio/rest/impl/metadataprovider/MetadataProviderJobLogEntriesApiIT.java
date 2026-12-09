package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MODIFY;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.PARSE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.EDIFACT;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INVOICE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

import io.restassured.response.ValidatableResponse;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.support.JournalRecordBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MetadataProviderJobLogEntriesApiIT extends AbstractJobLogEntriesApi {

  private static final String INVOICE_HRID = "228D126";
  private static final String VENDOR_NUMBER = "0704159";
  private static final String LINE_DESCRIPTION = "Some description";

  @DisplayName("should return empty dto when has no log records by specified job id and record id")
  @Test
  void shouldReturnEmptyDto_whenHasNoLogRecordsBySpecifiedJobIdAndRecordId() {
    // when & then
    given()
      .when()
      .get(JOB_LOG_ENTRIES_PATH + "/" + UUID.randomUUID() + "/records/" + UUID.randomUUID())
      .then()
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should return one instance id when marc bib updated and instance updated")
  @Test
  void shouldReturnOneInstanceId_whenMarcBibUpdatedAndInstanceUpdated() {
    // given
    save(
      parsed(),
      entry().updated(INSTANCE).entity(randomId(), "in00000000001").build(),
      entry().updated(INSTANCE).entity(randomId(), "in00000000001").build(),
      entry().action(MODIFY, MARC_BIBLIOGRAPHIC).entity(randomId(), null).title(TITLE).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("error", emptyOrNullString())
      .body("relatedInstanceInfo.idList.size()", is(1))
      .body("relatedInstanceInfo.hridList.size()", is(1))
      .body("relatedInstanceInfo.error", emptyOrNullString());
  }

  @DisplayName("should return marc bib updated by job and record ids")
  @Test
  void shouldReturnMarcBibUpdatedByJobAndRecordIds() {
    // given
    var entityId = randomId();
    save(
      parsed(),
      entry().created(MARC_BIBLIOGRAPHIC).entity(entityId, null).title(TITLE).build(),
      entry().updated(MARC_BIBLIOGRAPHIC).entity(entityId, null).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordId", is(entityId))
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("sourceRecordActionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return empty marc bib error and instance discarded when instance creation failed")
  @Test
  void shouldReturnEmptyMarcBibErrorAndInstanceDiscarded_whenInstanceCreationFailed() {
    // given
    var entityId = randomId();
    var entityHrid = "001";
    save(
      parsed(),
      entry().created(MARC_BIBLIOGRAPHIC).entity(entityId, entityHrid).title(TITLE).build(),
      entry().created(INSTANCE).entity(entityId, entityHrid).failed("error msg").build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("error", emptyOrNullString())
      .body("relatedInstanceInfo.idList[0]", is(entityId))
      .body("relatedInstanceInfo.hridList[0]", is(entityHrid))
      .body("relatedInstanceInfo.error", is("error msg"));
  }

  @DisplayName("should return not empty marc bib error when marc bib failed")
  @Test
  void shouldReturnNotEmptyMarcBibError_whenMarcBibFailed() {
    // given
    save(
      parsed(),
      entry().created(MARC_BIBLIOGRAPHIC).entity(randomId(), null).title(TITLE).failed("MarcBib error msg").build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("error", is("MarcBib error msg"));
  }

  @DisplayName("should return data for particular invoice line")
  @Test
  void shouldReturnDataForParticularInvoiceLine() {
    // given
    var invoiceId = randomId();
    var invoiceLineId = randomId();
    var invoiceLine = invoiceLine(1).entity(invoiceLineId, VENDOR_NUMBER + "-1").build();
    save(
      edifact(),
      invoice(invoiceId),
      invoiceLine,
      invoiceLine(2).entity(randomId(), VENDOR_NUMBER + "-2").build());

    // when
    var response = getRecordLogEntry(invoiceLine.getId());

    // then
    response
      .body("jobExecutionId", is(jobId))
      .body("sourceRecordId", is(incomingRecordId))
      .body("sourceRecordOrder", is("0"))
      .body("sourceRecordTitle", is(LINE_DESCRIPTION + "1"))
      .body("error", emptyOrNullString())
      .body("relatedInvoiceLineInfo.id", is(invoiceLineId))
      .body("relatedInvoiceLineInfo.fullInvoiceLineNumber", is(VENDOR_NUMBER + "-1"))
      .body("relatedInvoiceLineInfo.error", emptyOrNullString());
    assertInvoice(response, invoiceId);
    assertNoInventoryEntities(response);
  }

  @DisplayName("should return invoice line info with error")
  @Test
  void shouldReturnInvoiceLineInfoWithError() {
    // given
    var invoiceId = randomId();
    var errorMsg = "error-msg";
    var failedLine = invoiceLine(2).entity(null, VENDOR_NUMBER + "-2").failed(errorMsg).build();
    save(
      edifact(),
      invoice(invoiceId),
      invoiceLine(1).entity(randomId(), VENDOR_NUMBER + "-1").build(),
      failedLine);

    // when
    var response = getRecordLogEntry(failedLine.getId());

    // then
    response
      .body("jobExecutionId", is(jobId))
      .body("incomingRecordId", is(incomingRecordId))
      .body("sourceRecordOrder", is("0"))
      .body("sourceRecordTitle", is(LINE_DESCRIPTION + "2"))
      .body("error", emptyOrNullString())
      .body("relatedInvoiceLineInfo.id", nullValue())
      .body("relatedInvoiceLineInfo.fullInvoiceLineNumber", is(VENDOR_NUMBER + "-2"))
      .body("relatedInvoiceLineInfo.error", is(errorMsg));
    assertInvoice(response, invoiceId);
  }

  @DisplayName("should return central tenant id for marc record and instance when it is saved in journal record")
  @Test
  void shouldReturnCentralTenantIdForMarcRecordAndInstance_whenItIsSavedInJournalRecord() {
    // given
    var instanceId = randomId();
    var centralTenantId = "mobius";
    save(
      parsed(),
      entry().updated(MARC_BIBLIOGRAPHIC).entity(randomId(), null).title(TITLE).tenantId(centralTenantId).build(),
      entry().updated(INSTANCE).entity(instanceId, "in00000000001").tenantId(centralTenantId).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("sourceRecordTenantId", is(centralTenantId))
      .body("relatedInstanceInfo.idList[0]", is(instanceId))
      .body("relatedInstanceInfo.tenantId", is(centralTenantId))
      .body("error", emptyOrNullString());
  }

  @DisplayName("should return log when error during parse")
  @Test
  void shouldReturnLog_whenErrorDuringParse() {
    // given
    var errorMessage = "error message";
    save(
      entry().action(PARSE, null).failed(errorMessage).build(),
      entry().created(MARC_AUTHORITY).title(TITLE).failed(errorMessage).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("error", is(errorMessage))
      .body("sourceRecordActionStatus", is(ActionStatus.DISCARDED.value()));
  }

  private JournalRecord edifact() {
    return entry().created(EDIFACT).build();
  }

  private JournalRecord invoice(String invoiceId) {
    return entry().created(INVOICE).entity(invoiceId, INVOICE_HRID).title("INVOICE").build();
  }

  private JournalRecordBuilder invoiceLine(int number) {
    return entry().created(INVOICE).title(LINE_DESCRIPTION + number).order(number);
  }

  private static void assertNoInventoryEntities(ValidatableResponse response) {
    response
      .body("relatedInstanceInfo.idList", empty())
      .body("relatedInstanceInfo.hridList", empty())
      .body("relatedInstanceInfo.error", nullValue())
      .body("relatedHoldingsInfo", empty())
      .body("relatedItemInfo", empty())
      .body("relatedPoLineInfo.idList", empty())
      .body("relatedPoLineInfo.hridList", empty())
      .body("relatedPoLineInfo.error", emptyOrNullString());
  }

  private static void assertInvoice(ValidatableResponse response, String invoiceId) {
    response
      .body("relatedInvoiceInfo.idList[0]", is(invoiceId))
      .body("relatedInvoiceInfo.hridList[0]", is(INVOICE_HRID))
      .body("relatedInvoiceInfo.error", emptyOrNullString());
  }
}
