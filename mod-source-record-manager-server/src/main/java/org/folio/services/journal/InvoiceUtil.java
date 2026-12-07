package org.folio.services.journal;

import static org.apache.commons.lang3.StringUtils.isAnyEmpty;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.EntityType.EDIFACT_INVOICE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INVOICE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.json.jackson.DatabindCodec;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.StringUtils;
import org.folio.DataImportEventPayload;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.Record;

@Log4j2
public class InvoiceUtil {

  public static final String INVOICE_LINES_KEY = "INVOICE_LINES";
  public static final String INVOICE_LINES_ERRORS_KEY = "INVOICE_LINES_ERRORS";

  public static final String INVOICE_TITLE = "INVOICE";

  public static final String ERROR_INVOICE_TITLE = "ERROR_INVOICE";

  public static final String FIELD_DESCRIPTION = "description";
  public static final String FIELD_FOLIO_INVOICE_NO = "folioInvoiceNo";
  public static final String FIELD_ID = "id";
  public static final String FIELD_INVOICE_LINE_NUMBER = "invoiceLineNumber";
  public static final String FIELD_INVOICE_LINES = "invoiceLines";
  public static final String FIELD_INVOICE_NO = "invoiceNo";
  public static final String FIELD_INVOICE_ORDER = "invoiceOrder";
  public static final String FIELD_SOURCE_ID = "sourceId";
  public static final String FIELD_VENDOR_INVOICE_NO = "vendorInvoiceNo";

  public static final String JOURNAL_RECORD = "journalRecord";
  private static final String EVENT_HAS_NO_DATA_MSG =
    "Failed to handle %s event, because event payload context does not contain %s and/or %s and/or %s data";
  private static final String INVOICE_MAPPING_EXCEPTION_MSG = "Can`t map invoice: ";
  private static final String INVOICE_LINE_MAPPING_EXCEPTION_MSG = "Can`t map invoice line: ";

  private static final String NO_INVOICE_TITLE_MESSAGE = "No content";
  private static final String NO_VENDOR_INVOICE_NUMBER = "0";

  public static List<JournalRecord> buildJournalRecordByEvent(DataImportEventPayload event)
    throws JournalRecordMapperException, JsonProcessingException {
    String edifactAsString = event.getContext().get(EDIFACT_INVOICE.value());
    String invoiceAsString = event.getContext().get(INVOICE.value());
    String invoiceLinesAsString = event.getContext().get(INVOICE_LINES_KEY);

    if (isAnyEmpty(edifactAsString, invoiceAsString, invoiceLinesAsString)) {
      if (event.getContext().containsKey(DataImportContextKeys.ERROR)) {
        return buildErrorJournalRecord(event);
      }
      event.getContext().keySet().forEach(key -> {
        if (isNotEmpty(event.getContext().get(key))) {
          log.warn(key + ": " + event.getContext().get(key));
        }
      });
      throw new JournalRecordMapperException(String.format(EVENT_HAS_NO_DATA_MSG, event.getEventType(),
        EDIFACT_INVOICE.value(), INVOICE.value(), INVOICE_LINES_KEY));
    }

    LinkedList<JournalRecord> journalRecords = new LinkedList<>();
    Map<String, Object> journalInvoiceRecord = buildInvoiceRecord(event);
    journalRecords.add((JournalRecord) journalInvoiceRecord.get(JOURNAL_RECORD));
    journalRecords.addAll(buildInvoiceLineRecords(event,
      (String) journalInvoiceRecord.get(FIELD_INVOICE_NO),
      (Integer) journalInvoiceRecord.get(FIELD_INVOICE_ORDER),
      (String) journalInvoiceRecord.get(FIELD_SOURCE_ID), isInvoiceIncorrect(event)));

    return journalRecords;
  }

  private static Map<String, Object> buildInvoiceRecord(DataImportEventPayload eventPayload)
    throws JournalRecordMapperException {
    try {
      String edifactRecordAsString = eventPayload.getContext().get(EDIFACT_INVOICE.value());
      Record edifactRecord = Json.decodeValue(edifactRecordAsString, Record.class);

      String recordAsString = eventPayload.getContext().get(INVOICE.value());
      JsonObject invoiceJson = new JsonObject(recordAsString);
      Integer invoiceOrder = edifactRecord.getOrder() != null ? edifactRecord.getOrder() : 0;

      JournalRecord journalRecord =
        buildCreatedInvoiceRecord(eventPayload, edifactRecord, invoiceJson, invoiceOrder);

      return Map.of(
        FIELD_INVOICE_NO, StringUtils.isNotBlank(invoiceJson.getString(FIELD_VENDOR_INVOICE_NO))
                          ? invoiceJson.getString(FIELD_VENDOR_INVOICE_NO)
                          : NO_VENDOR_INVOICE_NUMBER,
        FIELD_SOURCE_ID, edifactRecord.getId(),
        FIELD_INVOICE_ORDER, invoiceOrder,
        JOURNAL_RECORD, journalRecord);
    } catch (Exception e) {
      throw new JournalRecordMapperException(INVOICE_MAPPING_EXCEPTION_MSG, e);
    }
  }

  private static JournalRecord buildCreatedInvoiceRecord(DataImportEventPayload eventPayload, Record edifactRecord,
                                                         JsonObject invoiceJson, Integer invoiceOrder) {
    return new JournalRecord()
      .withJobExecutionId(eventPayload.getJobExecutionId())
      .withSourceId(edifactRecord.getId())
      .withSourceRecordOrder(invoiceOrder)
      .withEntityType(INVOICE)
      .withEntityId(invoiceJson.getString(FIELD_ID))
      .withTitle(INVOICE_TITLE)
      .withEntityHrId(invoiceJson.getString(FIELD_FOLIO_INVOICE_NO))
      .withActionType(ActionType.CREATE)
      .withActionDate(new Date())
      .withActionStatus(isInvoiceIncorrect(eventPayload) ? ActionStatus.ERROR : ActionStatus.COMPLETED)
      .withTenantId(eventPayload.getTenant())
      .withError(eventPayload.getEventType().equals(DI_ERROR.value())
                 ? eventPayload.getContext().get(DataImportContextKeys.ERROR)
                 : "");
  }

  private static boolean isInvoiceIncorrect(DataImportEventPayload eventPayload) {
    return eventPayload.getContext().containsKey(DataImportContextKeys.ERROR) && !eventPayload.getContext()
      .containsKey(INVOICE_LINES_ERRORS_KEY);
  }

  private static LinkedList<JournalRecord> buildInvoiceLineRecords(DataImportEventPayload eventPayload,
                                                                   String invoiceNo, Integer invoiceOrder,
                                                                   String sourceId, boolean isInvoiceIncorrect)
    throws JournalRecordMapperException, JsonProcessingException {

    HashMap<String, String> errorInvoiceLinesMap = initErrorInvoiceLinesMap(eventPayload);
    LinkedList<JournalRecord> invoiceLines = new LinkedList<>();
    try {
      JsonObject jsonInvoiceLineCollection = new JsonObject(eventPayload.getContext().get(INVOICE_LINES_KEY));

      int sz = jsonInvoiceLineCollection.getJsonArray(FIELD_INVOICE_LINES).size();
      for (int i = 0; i < sz; i++) {
        JsonObject invoiceLine = jsonInvoiceLineCollection.getJsonArray(FIELD_INVOICE_LINES).getJsonObject(i);
        String invoiceLineNumber = getInvoiceLinesNumber(invoiceLine, i);
        JournalRecord journalRecord = buildInvoiceLineRecord(eventPayload, invoiceLine, invoiceLineNumber, sourceId)
          .withEntityHrId(invoiceNo + "-" + invoiceLineNumber)
          .withSourceRecordOrder((invoiceOrder + 1) * 10 + Integer.parseInt(invoiceLineNumber))
          .withActionStatus(isInvoiceIncorrect || errorInvoiceLinesMap.containsKey(invoiceLineNumber)
                            ? ActionStatus.ERROR
                            : ActionStatus.COMPLETED)
          .withError(isInvoiceIncorrect
                     ? eventPayload.getContext().get(DataImportContextKeys.ERROR)
                     : errorInvoiceLinesMap.getOrDefault(invoiceLineNumber, ""));

        invoiceLines.add(journalRecord);
      }
      return invoiceLines;
    } catch (Exception e) {
      throw new JournalRecordMapperException(INVOICE_LINE_MAPPING_EXCEPTION_MSG, e);
    }
  }

  private static JournalRecord buildInvoiceLineRecord(DataImportEventPayload eventPayload, JsonObject invoiceLine,
                                                      String invoiceLineNumber, String sourceId) {
    String description = invoiceLine.getString(FIELD_DESCRIPTION);
    return new JournalRecord()
      .withJobExecutionId(eventPayload.getJobExecutionId())
      .withSourceId(sourceId)
      .withEntityId(invoiceLine.getString(FIELD_ID))
      .withEntityType(INVOICE)
      .withTitle(StringUtils.isNotBlank(description) ? description : NO_INVOICE_TITLE_MESSAGE)
      .withActionType(ActionType.CREATE)
      .withActionDate(new Date())
      .withTenantId(eventPayload.getTenant());
  }

  private static List<JournalRecord> buildErrorJournalRecord(DataImportEventPayload eventPayload)
    throws JournalRecordMapperException {
    try {
      String edifactRecordAsString = eventPayload.getContext().get(EDIFACT_INVOICE.value());
      Record edifactRecord = Json.decodeValue(edifactRecordAsString, Record.class);

      Integer invoiceOrder = edifactRecord.getOrder() != null ? edifactRecord.getOrder() : 0;

      JournalRecord journalRecordInvoice = buildErrorRecord(eventPayload, edifactRecord, invoiceOrder)
        .withEntityType(INVOICE)
        .withTitle(ERROR_INVOICE_TITLE);

      JournalRecord journalRecordEdifact = buildErrorRecord(eventPayload, edifactRecord, invoiceOrder)
        .withEntityType(JournalRecord.EntityType.EDIFACT)
        .withEntityId(edifactRecord.getId());

      return Arrays.asList(journalRecordEdifact, journalRecordInvoice);
    } catch (Exception e) {
      throw new JournalRecordMapperException(INVOICE_MAPPING_EXCEPTION_MSG, e);
    }
  }

  private static JournalRecord buildErrorRecord(DataImportEventPayload eventPayload, Record edifactRecord,
                                                Integer invoiceOrder) {
    return new JournalRecord()
      .withJobExecutionId(eventPayload.getJobExecutionId())
      .withSourceId(edifactRecord.getId())
      .withSourceRecordOrder(invoiceOrder)
      .withActionType(ActionType.CREATE)
      .withActionDate(new Date())
      .withActionStatus(ActionStatus.ERROR)
      .withTenantId(eventPayload.getTenant())
      .withError(eventPayload.getContext().get(DataImportContextKeys.ERROR));
  }

  private static String getInvoiceLinesNumber(JsonObject invoiceLine, Integer id) {
    String invoiceLineNumber = invoiceLine.getString(FIELD_INVOICE_LINE_NUMBER);
    if (invoiceLineNumber == null || invoiceLineNumber.trim().isEmpty()) {
      invoiceLineNumber = String.valueOf(id + 1);
    }
    return invoiceLineNumber;
  }

  private static HashMap<String, String> initErrorInvoiceLinesMap(DataImportEventPayload eventPayload)
    throws JsonProcessingException {

    String errorInvoiceLines = eventPayload.getContext().get(INVOICE_LINES_ERRORS_KEY);
    if (isNotEmpty(errorInvoiceLines)) {
      return DatabindCodec.mapper().readValue(errorInvoiceLines, new TypeReference<>() {
      });
    }
    return new HashMap<>();
  }
}
