package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.PO_LINE;
import static org.folio.rest.jaxrs.model.MetadataProviderJobLogEntriesJobExecutionIdGetOrder.ASC;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import io.restassured.response.ValidatableResponse;
import java.util.Map;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.folio.support.JournalRecordBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MetadataProviderJobLogEntriesPoLineApiIT extends AbstractJobLogEntriesApi {

  private static final String OPEN_ORDER_ERROR = "The Material Type is required but not available in PO line";
  private static final String CREATE_PO_LINE_ERROR = "titleOrPackage must not be null";
  private static final String INSTANCE_HRID = "in001";
  private static final String ITEM_HRID = "it001";

  private final String marcBibId = randomId();
  private final String instanceId = randomId();
  private final String holdingsId = randomId();
  private final String itemId = randomId();
  private final String poLineId = randomId();
  private final String orderId = randomId();

  @DisplayName("should return po line with order id when marc create")
  @Test
  void shouldReturnPoLineWithOrderId_whenMarcCreate() {
    // given
    save(
      parsed(),
      createdMarcBib(),
      entry().created(PO_LINE).entity(randomId(), null).error("Test error").orderId(orderId).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("relatedPoLineInfo", notNullValue())
      .body("relatedPoLineInfo.orderId", is(orderId))
      .body("relatedPoLineInfo.error", is("Test error"));
  }

  @DisplayName("should return po line created and error when po line is created but failed to open order")
  @Test
  void shouldReturnPoLineCreatedAndError_whenPoLineIsCreatedButFailedToOpenOrder() {
    // given
    givenPoLineCreatedButOrderNotOpened();

    // when
    var response = getIncomingRecordLogEntry();

    // then
    response
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("sourceRecordActionStatus", is(ActionStatus.CREATED.value()))
      .body("relatedHoldingsInfo[0].id", is(holdingsId))
      .body("relatedHoldingsInfo[0].error", emptyOrNullString())
      .body("relatedPoLineInfo.actionStatus", is(ActionStatus.CREATED.value()))
      .body("relatedPoLineInfo.idList[0]", is(poLineId))
      .body("relatedPoLineInfo.error", is(OPEN_ORDER_ERROR))
      .body("relatedPoLineInfo.orderId", is(orderId));
    assertInstance(response, instanceId, INSTANCE_HRID);
    assertItem(response, 0, itemId, ITEM_HRID);
  }

  @DisplayName("should return po line record with title when order imported")
  @Test
  void shouldReturnPoLineRecordWithTitle_whenOrderImported() {
    // given
    save(
      parsed(),
      entry().created(PO_LINE).entity("poLineEntityID", null).title(TITLE).build());

    // when & then
    getIncomingRecordLogEntry()
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordActionStatus", is(ActionStatus.CREATED.value()));
  }

  @DisplayName("should return po line created and error message when po line is created but failed to open order")
  @Test
  void shouldReturnPoLineCreatedAndErrorMessage_whenPoLineIsCreatedButFailedToOpenOrder() {
    // given
    givenPoLineCreatedButOrderNotOpened();

    // when
    var response = getJobLogEntries(Map.of("limit", 100, "order", ASC.name()));

    // then
    assertSingleEntryWithCreatedPoLine(response);
  }

  /**
   * The test verifies the same scenario as in the
   * {@link #shouldReturnPoLineCreatedAndErrorMessage_whenPoLineIsCreatedButFailedToOpenOrder} test
   * but performs sorting by "order_action_status" because different approach/logic is executed
   * in the get_job_log_entries() DB function depending on specified sorting field.
   * By default, sorting is performed by "source_record_order" field.
   */
  @DisplayName(
    "should return po line created and error message when po line is created but failed to open order and sorting by "
    + "order action status")
  @Test
  void shouldReturnPoLineCreatedAndErrorMessage_whenPoLineIsCreatedButFailedToOpenOrderAndSortingByOrderActionStatus() {
    // given
    givenPoLineCreatedButOrderNotOpened();

    // when
    var response = getJobLogEntries(Map.of("limit", 100, "sortBy", "order_action_status", "order", ASC.name()));

    // then
    assertSingleEntryWithCreatedPoLine(response);
  }

  @DisplayName("should return po line status discarded when fail to create po line")
  @Test
  void shouldReturnPoLineStatusDiscarded_whenFailToCreatePoLine() {
    // given
    givenPoLineCreationFailed();

    // when
    var response = getJobLogEntries(Map.of("limit", 100, "order", ASC.name()));

    // then
    assertSingleEntryWithDiscardedPoLine(response);
  }

  /**
   * The test verifies the same scenario as in the
   * {@link #shouldReturnPoLineStatusDiscarded_whenFailToCreatePoLine} test
   * but performs sorting by "order_action_status" because different approach/logic is executed
   * in the get_job_log_entries() DB function depending on specified sorting field.
   * By default, sorting is performed by "source_record_order" field.
   */
  @DisplayName("should return po line status discarded when fail to create po line and sorting by order action status")
  @Test
  void shouldReturnPoLineStatusDiscarded_whenFailToCreatePoLineAndSortingByOrderActionStatus() {
    // given
    givenPoLineCreationFailed();

    // when
    var response = getJobLogEntries(Map.of("limit", 100, "sortBy", "order_action_status", "order", ASC.name()));

    // then
    assertSingleEntryWithDiscardedPoLine(response);
  }

  private void givenPoLineCreatedButOrderNotOpened() {
    save(
      parsed(),
      // reproduces 2 journal records saving for PO_LINE on intermediate event after order and PO line creation
      poLine().error(OPEN_ORDER_ERROR).orderId(orderId).build(),
      poLine().title(TITLE).error(OPEN_ORDER_ERROR).orderId(orderId).build(),
      entry().created(MARC_BIBLIOGRAPHIC).entity(marcBibId, null).title(TITLE).build(),
      entry().created(INSTANCE).entity(instanceId, INSTANCE_HRID).title(TITLE).build(),
      entry().created(HOLDINGS).entity(holdingsId, "ho001").title(TITLE).build(),
      entry().created(ITEM).entity(itemId, ITEM_HRID).title(TITLE).instanceId(instanceId).holdingsId(holdingsId)
        .build(),
      // reproduces 2 journal records saving for PO_LINE on event about failure to open the order
      poLine().title(TITLE).failed(OPEN_ORDER_ERROR).orderId(orderId).build(),
      poLine().title(TITLE).failed(OPEN_ORDER_ERROR).orderId(orderId).build());
  }

  private void givenPoLineCreationFailed() {
    save(
      parsed(),
      // reproduces 2 journal records saving for PO_LINE on event about failure to create poLine/order
      poLine().failed(CREATE_PO_LINE_ERROR).build(),
      poLine().title(TITLE).failed(CREATE_PO_LINE_ERROR).build());
  }

  private JournalRecordBuilder poLine() {
    return entry().created(PO_LINE).entity(poLineId, null);
  }

  private void assertSingleEntryWithCreatedPoLine(ValidatableResponse response) {
    response
      .body("totalRecords", is(1))
      .body("entries[0].incomingRecordId", is(incomingRecordId))
      .body("entries[0].sourceRecordId", is(marcBibId))
      .body("entries[0].sourceRecordTitle", is(TITLE))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].relatedInstanceInfo.idList[0]", is(instanceId))
      .body("entries[0].relatedInstanceInfo.hridList[0]", is(INSTANCE_HRID))
      .body("entries[0].relatedInstanceInfo.error", emptyOrNullString())
      .body("entries[0].relatedHoldingsInfo[0].id", is(holdingsId))
      .body("entries[0].relatedItemInfo[0].id", is(itemId))
      .body("entries[0].relatedItemInfo[0].hrid", is(ITEM_HRID))
      .body("entries[0].relatedItemInfo[0].error", emptyOrNullString())
      .body("entries[0].relatedPoLineInfo.actionStatus", is(ActionStatus.CREATED.value()))
      .body("entries[0].relatedPoLineInfo.idList[0]", is(poLineId))
      .body("entries[0].relatedPoLineInfo.error", is(OPEN_ORDER_ERROR))
      .body("entries[0].relatedPoLineInfo.orderId", is(orderId));
  }

  private void assertSingleEntryWithDiscardedPoLine(ValidatableResponse response) {
    response
      .body("totalRecords", is(1))
      .body("entries[0].incomingRecordId", is(incomingRecordId))
      .body("entries[0].sourceRecordId", emptyOrNullString())
      .body("entries[0].sourceRecordTitle", is(TITLE))
      .body("entries[0].sourceRecordOrder", is("0"))
      .body("entries[0].relatedPoLineInfo.actionStatus", is(ActionStatus.DISCARDED.value()))
      .body("entries[0].relatedPoLineInfo.error", is(CREATE_PO_LINE_ERROR));
  }
}
