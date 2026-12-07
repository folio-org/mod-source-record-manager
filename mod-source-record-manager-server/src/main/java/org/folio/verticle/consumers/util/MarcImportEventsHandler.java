package org.folio.verticle.consumers.util;

import static org.folio.rest.jaxrs.model.JournalRecord.ActionType.DELETE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.HOLDINGS;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.INSTANCE;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.ITEM;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_AUTHORITY;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.MARC_BIBLIOGRAPHIC;
import static org.folio.rest.jaxrs.model.JournalRecord.EntityType.PO_LINE;

import com.google.common.collect.Lists;
import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.IntStream;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.StringUtils;
import org.folio.DataImportEventPayload;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.JournalRecordService;
import org.folio.services.MappingRuleCache;
import org.folio.services.entity.MappingRuleCacheKey;
import org.folio.services.journal.JournalRecordMapperException;
import org.folio.services.journal.JournalService;
import org.folio.services.journal.JournalUtil;
import org.folio.services.util.ParsedRecordUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Log4j2
@Component
public class MarcImportEventsHandler implements SpecificEventHandler {

  public static final String INSTANCE_TITLE_FIELD_PATH = "title";

  public static final String NO_TITLE_MESSAGE = "No content";

  private static final Map<JournalRecord.EntityType, BiFunction<ParsedRecord, JsonObject, String>> TITLE_EXTRACTOR_MAP =
    Map.of(
      MARC_BIBLIOGRAPHIC, marcBibTitleExtractor(),
      MARC_AUTHORITY, marcAuthorityTitleExtractor()
    );
  private final MappingRuleCache mappingRuleCache;

  private final JournalRecordService journalRecordService;

  @Autowired
  public MarcImportEventsHandler(MappingRuleCache mappingRuleCache, JournalRecordService journalRecordService) {
    this.mappingRuleCache = mappingRuleCache;
    this.journalRecordService = journalRecordService;
  }

  public static Optional<String> getTitleFieldTagByInstanceFieldPath(JsonObject mappingRules) {
    return mappingRules.getMap().keySet().stream()
      .filter(fieldTag -> mappingRules.getJsonArray(fieldTag).stream()
        .map(JsonObject.class::cast)
        .anyMatch(fieldMappingRule -> INSTANCE_TITLE_FIELD_PATH.equals(fieldMappingRule.getString("target"))))
      .findFirst();
  }

  @Override
  public void handle(JournalService journalService, DataImportEventPayload eventPayload, String tenantId)
    throws JournalRecordMapperException {

    Optional<JournalParams> journalParamsOptional =
      JournalParams.JournalParamsEnum.getValue(eventPayload.getEventType()).getJournalParams(eventPayload);

    if (journalParamsOptional.isPresent()) {
      JournalParams journalParams = journalParamsOptional.get();
      List<JournalRecord> journalRecords = JournalUtil.buildJournalRecordsByEvent(eventPayload,
        journalParams.journalActionType(), journalParams.journalEntityType(), journalParams.journalActionStatus());

      Future.all(improveJournalRecordsIfNeeded(journalService, eventPayload, tenantId, journalRecords))
        .onComplete(e -> {
          List<JsonObject> jsonObjects = new ArrayList<>();
          journalRecords.forEach(journalRecord -> jsonObjects.add(JsonObject.mapFrom(journalRecord)));
          journalService.saveBatch(new JsonArray(jsonObjects), tenantId);
        });
    }
  }

  @Override
  public Future<Collection<JournalRecord>> transform(JournalService journalService, DataImportEventPayload eventPayload,
                                                     String tenantId) {
    Optional<JournalParams> journalParamsOptional =
      JournalParams.JournalParamsEnum.getValue(eventPayload.getEventType()).getJournalParams(eventPayload);

    if (journalParamsOptional.isPresent()) {
      JournalParams journalParams = journalParamsOptional.get();
      List<JournalRecord> journalRecords;
      try {
        journalRecords = JournalUtil.buildJournalRecordsByEvent(eventPayload,
          journalParams.journalActionType(), journalParams.journalEntityType(), journalParams.journalActionStatus());
      } catch (JournalRecordMapperException e) {
        log.warn("transform:: Error during build of journal records", e);
        return Future.failedFuture(e);
      }
      Future<Collection<JournalRecord>> improvedRecords =
        Future.all(improveJournalRecordsIfNeeded(journalService, eventPayload, tenantId, journalRecords))
          .map(ar -> ar.result().list());
      return improvedRecords.recover(th -> {
        log.warn("transform:: Error during journal record improve, journal records are saved without it", th);
        return Future.succeededFuture(journalRecords);
      });
    }
    return Future.succeededFuture(new ArrayList<>());
  }

  private static BiFunction<ParsedRecord, JsonObject, String> marcBibTitleExtractor() {
    return (parsedRecord, mappingRules) -> {
      Optional<String> titleFieldOptional = getTitleFieldTagByInstanceFieldPath(mappingRules);

      if (titleFieldOptional.isPresent()) {
        String titleFieldTag = titleFieldOptional.get();
        List<String> subfieldCodes = mappingRules.getJsonArray(titleFieldTag).stream()
          .map(JsonObject.class::cast)
          .filter(fieldMappingRule -> fieldMappingRule.getString("target").equals(INSTANCE_TITLE_FIELD_PATH))
          .flatMap(fieldMappingRule -> fieldMappingRule.getJsonArray("subfield").stream())
          .map(Object::toString)
          .toList();

        return subfieldCodes.isEmpty()
               ? null
               : ParsedRecordUtil.retrieveDataByField(parsedRecord, titleFieldTag, subfieldCodes);
      }
      return null;
    };
  }

  private static BiFunction<ParsedRecord, JsonObject, String> marcAuthorityTitleExtractor() {
    return (parsedRecord, mappingRules) -> IntStream.range(100, 199)
      .mapToObj(String::valueOf)
      .map(tagCode -> ParsedRecordUtil.retrieveDataByField(parsedRecord, tagCode))
      .filter(StringUtils::isNotBlank)
      .findFirst()
      .orElse(null);
  }

  private List<Future<JournalRecord>> improveJournalRecordsIfNeeded(JournalService journalService,
                                                                    DataImportEventPayload eventPayload,
                                                                    String tenantId,
                                                                    List<JournalRecord> journalRecords) {
    List<Future<JournalRecord>> futureRecords = new ArrayList<>();
    for (JournalRecord journalRecord : journalRecords) {
      if (StringUtils.isBlank(journalRecord.getTenantId())) {
        journalRecord.setTenantId(tenantId);
      }
      if (Objects.equals(journalRecord.getEntityType(), PO_LINE)) {
        processJournalRecordForOrder(journalService, tenantId, journalRecord);
      }
      futureRecords.add(populateRecordTitleIfNeeded(journalRecord, eventPayload));
    }
    return Lists.newArrayList(futureRecords);
  }

  private void processJournalRecordForOrder(JournalService journalService, String tenantId,
                                            JournalRecord journalRecord) {
    if (journalRecord.getOrderId() != null && journalRecord.getError() != null) {
      journalRecordService.updateErrorJournalRecordsByOrderIdAndJobExecution(journalRecord.getJobExecutionId(),
          journalRecord.getOrderId(), journalRecord.getError(), tenantId)
        .onComplete(e -> journalService.save(JsonObject.mapFrom(journalRecord), tenantId));
    } else {
      journalService.save(JsonObject.mapFrom(journalRecord), tenantId);
    }
  }

  private Future<JournalRecord> populateRecordTitleIfNeeded(JournalRecord journalRecord,
                                                            DataImportEventPayload eventPayload) {
    var entityType = journalRecord.getEntityType() == HOLDINGS || journalRecord.getEntityType() == ITEM
                     || journalRecord.getEntityType() == INSTANCE || journalRecord.getEntityType() == PO_LINE
                     ? MARC_BIBLIOGRAPHIC : journalRecord.getEntityType();

    if (entityType == MARC_BIBLIOGRAPHIC || entityType == MARC_AUTHORITY) {
      journalRecord.setTitle(NO_TITLE_MESSAGE);
      String recordAsString = extractRecordForTitle(journalRecord, entityType, eventPayload);
      if (StringUtils.isNotBlank(recordAsString)) {
        var parsedRecord = Json.decodeValue(recordAsString, Record.class).getParsedRecord();
        return mappingRuleCache.get(new MappingRuleCacheKey(eventPayload.getTenant(), entityType))
          .compose(ruleOptional -> applyExtractedTitle(journalRecord, entityType, parsedRecord, ruleOptional));
      }
    }
    return Future.succeededFuture(journalRecord);
  }

  private Future<JournalRecord> applyExtractedTitle(JournalRecord journalRecord, JournalRecord.EntityType entityType,
                                                    ParsedRecord parsedRecord, Optional<JsonObject> ruleOptional) {
    return ruleOptional
      .map(mappingRules -> {
        var titleExtractor = TITLE_EXTRACTOR_MAP.get(entityType);
        if (titleExtractor == null || parsedRecord == null) {
          return null;
        }

        return titleExtractor.apply(parsedRecord, mappingRules);
      })
      .map(title -> {
        if (title.isEmpty()) {
          title = NO_TITLE_MESSAGE;
        }
        return Future.succeededFuture(journalRecord.withTitle(title));
      })
      .orElseGet(() -> Future.succeededFuture(journalRecord));
  }

  /**
   * Chooses the record the log title is read from.
   *
   * <p>
   * The log should show the title of the record that was actually
   * deleted rather than the vendor's version of it. Falls back to the incoming record when
   * the deleted one is unavailable.
   */
  private String extractRecordForTitle(JournalRecord journalRecord, JournalRecord.EntityType entityType,
                                       DataImportEventPayload eventPayload) {
    var context = eventPayload.getContext();
    if (journalRecord.getActionType() == DELETE && entityType == MARC_AUTHORITY) {
      var deletedRecord = context.get(JournalUtil.DELETED_MARC_AUTHORITY_KEY);
      if (StringUtils.isNotBlank(deletedRecord)) {
        return deletedRecord;
      }
    }
    return context.get(entityType.value());
  }
}
