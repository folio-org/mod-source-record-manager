package org.folio.rest.impl.metadataprovider;

import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.PO_LINE;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.is;

import io.restassured.response.ValidatableResponse;
import java.util.Map;
import java.util.stream.IntStream;
import org.folio.rest.jaxrs.model.ActionStatus;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MetadataProviderJobLogEntriesHoldingsItemsApiIT extends AbstractJobLogEntriesApi {

  private static final String INSTANCE_HRID = "i001";
  private static final String HOLDINGS_HRID = "h001";
  private static final String ITEM_HRID = "it001";
  private static final String[] HOLDINGS_HRIDS = {HOLDINGS_HRID, "h002", "h003"};

  @DisplayName("should return instance id when holdings created")
  @Test
  void shouldReturnInstanceId_whenHoldingsCreated() {
    // given
    var instanceId = randomId();
    var holdingsId = randomId();
    save(
      parsed(),
      createdMarcBib(),
      entry().created(INSTANCE).entity(instanceId, "in00000000001").title(TITLE).build(),
      entry().created(HOLDINGS).entity(holdingsId, "ho00000000001").title(TITLE).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    response
      .body("sourceRecordOrder", is("0"))
      .body("error", emptyOrNullString())
      .body("relatedInstanceInfo.idList[0]", is(instanceId))
      .body("relatedInstanceInfo.error", emptyOrNullString());
    assertHoldings(response, 0, holdingsId, "ho00000000001");
  }

  @DisplayName("should return non discarded holdings entities when updated")
  @Test
  void shouldReturnNonDiscardedHoldingsEntities_whenUpdated() {
    // given
    var instanceId = randomId();
    var holdingsId = randomId();
    save(
      parsed(),
      nonMatched(MARC_BIBLIOGRAPHIC),
      matched(MARC_BIBLIOGRAPHIC),
      nonMatched(HOLDINGS),
      nonMatched(INSTANCE),
      entry().updated(HOLDINGS).entity(holdingsId, HOLDINGS_HRID).title(TITLE).build(),
      entry().updated(INSTANCE).entity(instanceId, INSTANCE_HRID).title(TITLE).build(),
      matched(INSTANCE),
      entry().updated(MARC_BIBLIOGRAPHIC).entity(randomId(), null).title(TITLE).build());

    // when & then
    getJobLogEntries(Map.of())
      .body("entries[0].jobExecutionId", is(jobId))
      .body("entries[0].relatedHoldingsInfo[0].id", is(holdingsId))
      .body("entries[0].relatedHoldingsInfo[0].actionStatus", is("UPDATED"))
      .body("entries[0].relatedInstanceInfo.idList[0]", is(instanceId));
  }

  @DisplayName("should return marc bib and all entities without errors")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithoutErrors() {
    // given
    var instanceId = randomId();
    var holdingsId = randomId();
    var itemId = randomId();
    var poLineId = randomId();
    var poLineHrid = "po001";
    save(
      parsed(),
      createdMarcBib(),
      entry().created(INSTANCE).entity(instanceId, INSTANCE_HRID).build(),
      entry().created(HOLDINGS).entity(holdingsId, HOLDINGS_HRID).instanceId(instanceId).build(),
      entry().created(ITEM).entity(itemId, ITEM_HRID).instanceId(instanceId).holdingsId(holdingsId).build(),
      entry().created(PO_LINE).entity(poLineId, poLineHrid).instanceId(instanceId).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    assertHoldings(response, 0, holdingsId, HOLDINGS_HRID);
    assertItem(response, 0, itemId, ITEM_HRID);
    response
      .body("relatedPoLineInfo.idList[0]", is(poLineId))
      .body("relatedPoLineInfo.hridList[0]", is(poLineHrid))
      .body("relatedPoLineInfo.error", emptyOrNullString());
    assertNoInvoice(response);
  }

  @DisplayName("should return discarded for holdings when no holdings created")
  @Test
  void shouldReturnDiscardedForHoldings_whenNoHoldingsCreated() {
    // given
    var instanceId = randomId();
    var error = "testError";
    save(
      parsed(),
      createdMarcBib(),
      entry().created(INSTANCE).entity(instanceId, INSTANCE_HRID).build(),
      entry().created(HOLDINGS).title(TITLE).failed(error).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    response
      .body("relatedHoldingsInfo[0].id", emptyOrNullString())
      .body("relatedHoldingsInfo[0].hrid", emptyOrNullString())
      .body("relatedHoldingsInfo[0].error", is(error));
  }

  @DisplayName("should return discarded for items when no items created")
  @Test
  void shouldReturnDiscardedForItems_whenNoItemsCreated() {
    // given
    var instanceId = randomId();
    var holdingsId = randomId();
    var error = "testError";
    save(
      parsed(),
      createdMarcBib(),
      entry().created(INSTANCE).entity(instanceId, INSTANCE_HRID).build(),
      entry().created(HOLDINGS).entity(holdingsId, HOLDINGS_HRID).title(TITLE).instanceId(instanceId).build(),
      entry().created(ITEM).title(TITLE).failed(error).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    assertHoldings(response, 0, holdingsId, HOLDINGS_HRID);
    response
      .body("relatedItemInfo[0].id", emptyOrNullString())
      .body("relatedItemInfo[0].hrid", emptyOrNullString())
      .body("relatedItemInfo[0].error", is(error));
  }

  @DisplayName("should return marc bib and all entities with multiple items holdings")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithMultipleItemsHoldings() {
    // given
    var instanceId = randomId();
    var holdingsIds = randomIds(3);
    var locationIds = randomIds(3);
    var itemIds = randomIds(4);
    String[] itemHrids = {ITEM_HRID, "it002", "it003", "it004"};
    var errorMsg = "test error";
    saveThreeHoldings(instanceId, holdingsIds, locationIds);
    save(
      parsed(), createdMarcBib(), entry().created(INSTANCE).entity(instanceId, INSTANCE_HRID).build(),
      itemOf(instanceId, holdingsIds[0], itemIds[0], itemHrids[0]),
      itemOf(instanceId, holdingsIds[1], itemIds[1], itemHrids[1]),
      itemOf(instanceId, holdingsIds[1], itemIds[2], itemHrids[2]),
      entry().created(ITEM).entity(itemIds[3], null).failed(errorMsg).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    assertThreeHoldings(response, holdingsIds, locationIds);
    assertItem(response, 0, itemIds[0], itemHrids[0])
      .body("relatedItemInfo[0].holdingsId", is(holdingsIds[0]));
    assertItem(response, 2, itemIds[2], itemHrids[2])
      .body("relatedItemInfo[2].holdingsId", is(holdingsIds[1]));
    assertFailedItem(response, itemIds[3], errorMsg);
    assertNoInvoice(response);
  }

  @DisplayName("should return marc bib and all entities with items holdings without discarded")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithItemsHoldingsWithoutDiscarded() {
    // given
    var instanceId = randomId();
    var holdingsId = randomId();
    var itemId = randomId();
    var locationId = randomId();
    save(
      parsed(),
      createdMarcBib(),
      titledInstance(instanceId),
      nonMatched(HOLDINGS),
      nonMatched(MARC_BIBLIOGRAPHIC),
      nonMatched(ITEM),
      titledHoldingsAt(instanceId, holdingsId, locationId),
      titledItem(instanceId, holdingsId, itemId));

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    response
      .body("relatedHoldingsInfo.size()", is(1))
      .body("relatedHoldingsInfo[0].permanentLocationId", is(locationId))
      .body("relatedItemInfo.size()", is(1))
      .body("relatedItemInfo[0].holdingsId", is(holdingsId));
    assertHoldings(response, 0, holdingsId, HOLDINGS_HRID);
    assertItem(response, 0, itemId, ITEM_HRID);
    assertNoInvoice(response);
  }

  @DisplayName("should return items holdings with updated action")
  @Test
  void shouldReturnItemsHoldingsWithUpdatedAction() {
    // given
    var instanceId = randomId();
    var holdingsId = randomId();
    var itemId = randomId();
    save(
      parsed(),
      createdMarcBib(),
      titledInstance(instanceId),
      entry().updated(ITEM).entity(itemId, ITEM_HRID).title(TITLE).instanceId(instanceId).holdingsId(holdingsId)
        .build(),
      entry().updated(HOLDINGS).entity(holdingsId, HOLDINGS_HRID).title(TITLE).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    response
      .body("relatedHoldingsInfo.size()", is(1))
      .body("relatedHoldingsInfo[0].actionStatus", is("UPDATED"))
      .body("relatedItemInfo.size()", is(1))
      .body("relatedItemInfo[0].holdingsId", is(holdingsId))
      .body("relatedItemInfo[0].actionStatus", is("UPDATED"));
    assertHoldings(response, 0, holdingsId, HOLDINGS_HRID);
    assertItem(response, 0, itemId, ITEM_HRID);
  }

  @DisplayName("should return marc bib and all entities with discarded items holdings")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithDiscardedItemsHoldings() {
    // given
    var instanceId = randomId();
    save(
      parsed(),
      createdMarcBib(),
      titledInstance(instanceId),
      nonMatched(HOLDINGS),
      nonMatched(MARC_BIBLIOGRAPHIC),
      nonMatched(ITEM));

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    response
      .body("relatedHoldingsInfo.size()", is(1))
      .body("relatedHoldingsInfo[0].id", emptyOrNullString())
      .body("relatedHoldingsInfo[0].hrid", emptyOrNullString())
      .body("relatedHoldingsInfo[0].permanentLocationId", emptyOrNullString())
      .body("relatedHoldingsInfo[0].error", emptyOrNullString())
      .body("relatedItemInfo.size()", is(1))
      .body("relatedItemInfo[0].id", emptyOrNullString())
      .body("relatedItemInfo[0].hrid", emptyOrNullString())
      .body("relatedItemInfo[0].holdingsId", emptyOrNullString())
      .body("relatedItemInfo[0].error", emptyOrNullString());
    assertNoInvoice(response);
  }

  @DisplayName("should return marc bib and all entities with multiple items update")
  @Test
  void shouldReturnMarcBibAndAllEntitiesWithMultipleItemsUpdate() {
    // given
    var instanceId = randomId();
    var holdingsIds = randomIds(2);
    var itemIds = randomIds(2);
    String[] itemHrids = {ITEM_HRID, "it002"};
    save(
      parsed(),
      createdMarcBib(),
      entry().created(INSTANCE).entity(instanceId, INSTANCE_HRID).build(),
      entry().updated(ITEM).entity(itemIds[0], itemHrids[0]).instanceId(instanceId).holdingsId(holdingsIds[0]).build(),
      entry().updated(ITEM).entity(itemIds[1], itemHrids[1]).instanceId(instanceId).holdingsId(holdingsIds[1]).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    assertTitledEntryWithInstance(response, instanceId);
    response
      .body("relatedHoldingsInfo.size()", is(2))
      .body("relatedHoldingsInfo[0].id", in(holdingsIds))
      .body("relatedHoldingsInfo[1].id", in(holdingsIds))
      .body("relatedItemInfo[0].id", in(itemIds))
      .body("relatedItemInfo[0].hrid", in(itemHrids))
      .body("relatedItemInfo[0].error", emptyOrNullString())
      .body("relatedItemInfo[1].id", in(itemIds))
      .body("relatedItemInfo[1].hrid", in(itemHrids))
      .body("relatedItemInfo[1].error", emptyOrNullString());
    assertNoInvoice(response);
  }

  @DisplayName("should return holdings data when holdings powered by marc holdings was created")
  @Test
  void shouldReturnHoldingsData_whenHoldingsPoweredByMarcHoldingsWasCreated() {
    // given
    var marcHoldingsId = randomId();
    var holdingsId = randomId();
    var holdingsHrid = "ho00000000001";
    var locationId = randomId();
    save(
      parsed(),
      entry().created(MARC_HOLDINGS).entity(marcHoldingsId, null).build(),
      entry().created(HOLDINGS).entity(holdingsId, holdingsHrid).permanentLocationId(locationId).build());

    // when
    var response = getIncomingRecordLogEntry();

    // then
    response
      .body("sourceRecordId", is(marcHoldingsId))
      .body("sourceRecordOrder", is("0"))
      .body("relatedHoldingsInfo.size()", is(1))
      .body("relatedHoldingsInfo[0].actionStatus", is(ActionStatus.CREATED.value()))
      .body("relatedHoldingsInfo[0].permanentLocationId", is(locationId))
      .body("error", emptyOrNullString());
    assertHoldings(response, 0, holdingsId, holdingsHrid);
  }

  private JournalRecord titledInstance(String instanceId) {
    return entry().created(INSTANCE).entity(instanceId, INSTANCE_HRID).title(TITLE).build();
  }

  private JournalRecord titledHoldingsAt(String instanceId, String holdingsId, String locationId) {
    return entry().created(HOLDINGS).entity(holdingsId, HOLDINGS_HRID).title(TITLE).instanceId(instanceId)
      .permanentLocationId(locationId).build();
  }

  private JournalRecord titledItem(String instanceId, String holdingsId, String itemId) {
    return entry().created(ITEM).entity(itemId, ITEM_HRID).title(TITLE).instanceId(instanceId)
      .holdingsId(holdingsId).build();
  }

  private JournalRecord holdingsAt(String instanceId, String holdingsId, String hrid, String locationId) {
    return entry().created(HOLDINGS).entity(holdingsId, hrid).instanceId(instanceId)
      .permanentLocationId(locationId).build();
  }

  private JournalRecord itemOf(String instanceId, String holdingsId, String itemId, String hrid) {
    return entry().created(ITEM).entity(itemId, hrid).instanceId(instanceId).holdingsId(holdingsId).build();
  }

  private static void assertTitledEntryWithInstance(ValidatableResponse response, String instanceId) {
    response
      .body("sourceRecordTitle", is(TITLE))
      .body("sourceRecordOrder", is("0"))
      .body("error", emptyOrNullString());
    assertInstance(response, instanceId, INSTANCE_HRID);
  }

  private static void assertThreeHoldings(ValidatableResponse response, String[] ids, String[] locationIds) {
    response.body("relatedHoldingsInfo.size()", is(3));
    assertHoldings(response, 0, ids[0], HOLDINGS_HRIDS[0])
      .body("relatedHoldingsInfo[0].permanentLocationId", is(locationIds[0]));
    assertHoldings(response, 1, ids[1], HOLDINGS_HRIDS[1])
      .body("relatedHoldingsInfo[1].permanentLocationId", is(locationIds[1]));
    assertHoldings(response, 2, ids[2], HOLDINGS_HRIDS[2])
      .body("relatedHoldingsInfo[2].permanentLocationId", is(locationIds[2]));
  }

  private static void assertFailedItem(ValidatableResponse response, String itemId, String error) {
    response
      .body("relatedItemInfo[3].id", is(itemId))
      .body("relatedItemInfo[3].hrid", emptyOrNullString())
      .body("relatedItemInfo[3].holdingsId", emptyOrNullString())
      .body("relatedItemInfo[3].error", is(error));
  }

  private static String[] randomIds(int count) {
    return IntStream.range(0, count).mapToObj(i -> randomId()).toArray(String[]::new);
  }

  private void saveThreeHoldings(String instanceId, String[] holdingsIds, String[] locationIds) {
    save(
      holdingsAt(instanceId, holdingsIds[0], HOLDINGS_HRIDS[0], locationIds[0]),
      holdingsAt(instanceId, holdingsIds[1], HOLDINGS_HRIDS[1], locationIds[1]),
      holdingsAt(instanceId, holdingsIds[2], HOLDINGS_HRIDS[2], locationIds[2]));
  }
}
