package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.from;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionStatus.COMPLETED;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.NON_MATCH;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.services.JournalEventFixture.assertDatedRecord;
import static org.folio.services.JournalEventFixture.payload;
import static org.folio.services.JournalEventFixture.recordJson;
import static org.folio.services.JournalEventFixture.uuid;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import io.vertx.core.json.JsonObject;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.folio.dataimport.util.DataImportContextKeys;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class JournalUtilMatchEventTest {

  @ParameterizedTest(name = "{0}")
  @MethodSource("matchEvents")
  @DisplayName("should build two journal records without entity ids when a match or non-match event is handled")
  void shouldBuildTwoJournalRecordsWithoutEntityId_whenMatchOrNonMatchEvent(String eventType,
                                                                            JournalRecord.ActionType action,
                                                                            JournalRecord.EntityType recordType,
                                                                            JournalRecord.EntityType firstType,
                                                                            JournalRecord.EntityType secondType,
                                                                            JsonObject recordFields,
                                                                            Map<String, String> entities)
    throws JournalRecordMapperException {
    // given
    var snapshotId = uuid();
    var incomingRecordId = uuid();
    var context = new HashMap<>(entities);
    context.put(recordType.value(), recordJson(snapshotId).mergeIn(recordFields).encode());
    context.put(DataImportContextKeys.INCOMING_RECORD_ID, incomingRecordId);

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByEvent(
      payload(eventType, context), action, firstType, COMPLETED);

    // then
    assertThat(journalRecords).hasSize(2);
    assertDatedRecord(journalRecords.get(0), snapshotId, incomingRecordId, firstType, action, COMPLETED)
      .returns(null, from(JournalRecord::getEntityId));
    assertDatedRecord(journalRecords.get(1), snapshotId, incomingRecordId, secondType, action, COMPLETED)
      .returns(null, from(JournalRecord::getEntityId));
  }

  private static Stream<Arguments> matchEvents() {
    var noFields = new JsonObject();
    var matchedId = new JsonObject().put("matchedId", uuid());
    var instance = Map.of(INSTANCE.value(), new JsonObject().put("id", uuid()).encode());
    var authority = Map.of(AUTHORITY.value(), new JsonObject().put("id", uuid()).encode());
    return Stream.of(
      arguments("DI_SRS_MARC_BIB_RECORD_NOT_MATCHED", NON_MATCH, MARC_BIBLIOGRAPHIC, MARC_BIBLIOGRAPHIC, INSTANCE,
        noFields, Map.of()),
      arguments("DI_SRS_MARC_BIB_RECORD_MATCHED", MATCH, MARC_BIBLIOGRAPHIC, MARC_BIBLIOGRAPHIC, INSTANCE,
        matchedId, instance),
      arguments("DI_INVENTORY_INSTANCE_NOT_MATCHED", NON_MATCH, MARC_BIBLIOGRAPHIC, INSTANCE, MARC_BIBLIOGRAPHIC,
        noFields, Map.of()),
      arguments("DI_INVENTORY_INSTANCE_MATCHED", MATCH, MARC_BIBLIOGRAPHIC, INSTANCE, MARC_BIBLIOGRAPHIC,
        matchedId, instance),
      arguments("DI_SRS_MARC_AUTHORITY_RECORD_NOT_MATCHED", NON_MATCH, MARC_AUTHORITY, MARC_AUTHORITY, AUTHORITY,
        noFields, Map.of()),
      arguments("DI_SRS_MARC_AUTHORITY_RECORD_MATCHED", MATCH, MARC_AUTHORITY, MARC_AUTHORITY, AUTHORITY,
        matchedId, authority));
  }
}
