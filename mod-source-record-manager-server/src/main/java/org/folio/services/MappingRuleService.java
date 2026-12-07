package org.folio.services;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import java.util.Optional;
import org.folio.Record;

/**
 * Mapping rules service.
 */
public interface MappingRuleService {

  /**
   * Returns rules in JsonObject.
   *
   * @param tenantId   tenant
   * @param recordType type of rules (MARC_BIB or MARK_HOLDING)
   * @return optional with rules in JsonObject
   */
  Future<Optional<JsonObject>> get(Record.RecordType recordType, String tenantId);

  /**
   * Saves default rules from resources classpath.
   *
   * @param tenantId   tenant
   * @param recordType type of rules (MARC_BIB or MARK_HOLDING)
   * @return future
   */
  Future<Void> saveDefaultRules(Record.RecordType recordType, String tenantId);

  /**
   * Updates rules.
   *
   * @param rules      rules
   * @param tenantId   tenant
   * @param recordType type of rules (MARC_BIB or MARK_HOLDING)
   * @return rules in JsonObject
   */
  Future<JsonObject> update(String rules, Record.RecordType recordType, String tenantId);

  /**
   * Force updates rules from internal call.
   *
   * @param rules      rules
   * @param tenantId   tenant
   * @param recordType type of rules (MARC_BIB or MARK_HOLDING or MARC_AUTHORITY)
   * @return rules in JsonObject
   */
  Future<JsonObject> internalUpdate(String rules, Record.RecordType recordType, String tenantId);

  /**
   * Updates existing rules with default rules.
   *
   * @param tenantId   tenant
   * @param recordType type of rules (MARC_BIB or MARK_HOLDING)
   * @return restored rules
   */
  Future<JsonObject> restore(Record.RecordType recordType, String tenantId);
}
