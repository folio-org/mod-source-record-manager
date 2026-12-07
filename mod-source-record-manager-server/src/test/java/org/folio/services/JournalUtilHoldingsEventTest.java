package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.from;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.COMPLETED;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.CREATE;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_HOLDINGS;
import static org.folio.services.JournalEventFixture.assertDatedRecord;
import static org.folio.services.JournalEventFixture.holdingsJson;
import static org.folio.services.JournalEventFixture.jsonArray;
import static org.folio.services.JournalEventFixture.payload;
import static org.folio.services.JournalEventFixture.recordContext;
import static org.folio.services.JournalEventFixture.uuid;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import io.vertx.core.json.JsonObject;
import java.util.function.Function;
import java.util.stream.Stream;
import org.assertj.core.api.ObjectAssert;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class JournalUtilHoldingsEventTest {

  @Test
  @DisplayName("should build a holdings journal record when no entity is present in the context")
  void shouldBuildHoldingsJournalRecord_whenNoEntityPresent() throws JournalRecordMapperException {
    // given
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(DataImportContextKeys.NOT_MATCHED_NUMBER, "1");

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_INVENTORY_HOLDING_NOT_MATCHED", context), NON_MATCH, HOLDINGS, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertDatedRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, HOLDINGS, NON_MATCH, COMPLETED);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("singleHoldingsRepresentations")
  @DisplayName("should build a holdings journal record when a single holdings is created")
  void shouldBuildHoldingsJournalRecord_whenSingleHoldingsCreated(String representation,
                                                                  JournalRecord.EntityType recordType,
                                                                  Function<JsonObject, String> encoder)
    throws JournalRecordMapperException {
    // given
    var instanceId = uuid();
    var holdingsId = uuid();
    var holdingsHrid = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(recordType, snapshotId, incomingRecordId);
    context.put(HOLDINGS.value(), encoder.apply(holdingsJson(holdingsId, holdingsHrid, instanceId)));

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_INVENTORY_HOLDING_CREATED", context), CREATE, HOLDINGS, COMPLETED);

    // then
    assertThat(journalRecords).isNotEmpty();
    assertHoldingsRecord(journalRecords.getFirst(), snapshotId, incomingRecordId, holdingsId, holdingsHrid, instanceId);
  }

  @Test
  @DisplayName("should build a journal record per holdings when multiple holdings are created")
  void shouldBuildJournalRecordPerHoldings_whenMultipleHoldingsCreated() throws JournalRecordMapperException {
    // given
    var instanceId = uuid();
    var firstHoldingsId = uuid();
    var secondHoldingsId = uuid();
    var firstHoldingsHrid = uuid();
    var secondHoldingsHrid = uuid();
    var firstLocationId = uuid();
    var secondLocationId = uuid();
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = recordContext(MARC_BIBLIOGRAPHIC, snapshotId, incomingRecordId);
    context.put(HOLDINGS.value(), jsonArray(
      holdingsJson(firstHoldingsId, firstHoldingsHrid, instanceId).put("permanentLocationId", firstLocationId),
      holdingsJson(secondHoldingsId, secondHoldingsHrid, instanceId).put("permanentLocationId", secondLocationId)));

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload("DI_INVENTORY_HOLDING_CREATED", context), CREATE, HOLDINGS, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(2);
    assertHoldingsRecord(journalRecords.get(0), snapshotId, incomingRecordId, firstHoldingsId, firstHoldingsHrid,
      instanceId).returns(firstLocationId, from(JournalRecord::getPermanentLocationId));
    assertHoldingsRecord(journalRecords.get(1), snapshotId, incomingRecordId, secondHoldingsId, secondHoldingsHrid,
      instanceId).returns(secondLocationId, from(JournalRecord::getPermanentLocationId));
  }

  private static ObjectAssert<JournalRecord> assertHoldingsRecord(JournalRecord actual, String snapshotId,
                                                                  String incomingRecordId, String holdingsId,
                                                                  String holdingsHrid, String instanceId) {
    return assertDatedRecord(actual, snapshotId, incomingRecordId, HOLDINGS, CREATE, COMPLETED)
      .returns(holdingsId, from(JournalRecord::getEntityId))
      .returns(holdingsHrid, from(JournalRecord::getEntityHrId))
      .returns(instanceId, from(JournalRecord::getInstanceId));
  }

  private static Stream<Arguments> singleHoldingsRepresentations() {
    Function<JsonObject, String> asObject = JsonObject::encode;
    Function<JsonObject, String> asArray = holdings -> jsonArray(holdings);
    return Stream.of(
      arguments("holdings object with MARC holdings record", MARC_HOLDINGS, asObject),
      arguments("holdings array with MARC bib record", MARC_BIBLIOGRAPHIC, asArray));
  }
}
