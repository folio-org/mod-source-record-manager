package org.folio.services;

import com.google.common.io.Resources;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.function.Function;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.InternalServerErrorException;
import lombok.extern.log4j.Log4j2;
import org.folio.Record;
import org.folio.dao.MappingRuleDao;
import org.folio.services.entity.MappingRuleCacheKey;
import org.springframework.stereotype.Service;

@Log4j2
@Service
public class MappingRuleServiceImpl implements MappingRuleService {

  private static final Charset DEFAULT_RULES_ENCODING = StandardCharsets.UTF_8;
  private static final String DEFAULT_BIB_RULES_PATH = "rules/marc_bib_rules.json";
  private static final String DEFAULT_HOLDINGS_RULES_PATH = "rules/marc_holdings_rules.json";
  private static final String DEFAULT_AUTHORITY_RULES_PATH = "rules/marc_authority_rules.json";

  private final MappingRuleDao mappingRuleDao;
  private final MappingRuleCache mappingRuleCache;

  public MappingRuleServiceImpl(MappingRuleDao mappingRuleDao, MappingRuleCache mappingRuleCache) {
    this.mappingRuleDao = mappingRuleDao;
    this.mappingRuleCache = mappingRuleCache;
  }

  @Override
  public Future<Optional<JsonObject>> get(Record.RecordType recordType, String tenantId) {
    return mappingRuleDao.get(recordType, tenantId);
  }

  @Override
  public Future<Void> saveDefaultRules(Record.RecordType recordType, String tenantId) {
    log.debug("saveDefaultRules:: recordType {}, tenantId {}", recordType, tenantId);
    Promise<Void> promise = Promise.promise();
    Optional<String> optionalRules = receiveDefaultRules(recordType);

    if (optionalRules.isPresent()) {
      String rules = optionalRules.get();
      if (isValidJson(rules)) {
        saveRules(recordType, tenantId, rules, promise);
      } else {
        String errorMessage = "Can not work with rules in non-JSON format";
        log.warn(errorMessage);
        promise.fail(new InternalServerErrorException(errorMessage));
      }
    } else {
      String errorMessage = "No default rules found";
      log.warn(errorMessage);
      promise.fail(errorMessage);
    }
    return promise.future();
  }

  @Override
  public Future<JsonObject> update(String rules, Record.RecordType recordType, String tenantId) {
    return update(rules, recordType, tenantId, false);
  }

  private Future<JsonObject> update(String rules, Record.RecordType recordType, String tenantId, boolean internal) {
    Promise<JsonObject> promise = Promise.promise();
    rejectUnsupportedType(recordType, promise, internal);
    return promise.future().compose(v -> updateRules(rules, recordType, tenantId));
  }

  @Override
  public Future<JsonObject> internalUpdate(String rules, Record.RecordType recordType, String tenantId) {
    return update(rules, recordType, tenantId, true);
  }

  @Override
  public Future<JsonObject> restore(Record.RecordType recordType, String tenantId) {
    Promise<JsonObject> promise = Promise.promise();
    Optional<String> optionalRules = receiveDefaultRules(recordType);

    if (optionalRules.isPresent()) {
      updateRules(optionalRules.get(), recordType, tenantId).onComplete(promise);
    } else {
      String errorMessage = "No rules found in resources";
      log.warn(errorMessage);
      promise.fail(new InternalServerErrorException(errorMessage));
    }
    return promise.future();
  }

  private void saveRules(Record.RecordType recordType, String tenantId, String rules, Promise<Void> promise) {
    mappingRuleDao.get(recordType, tenantId)
      .compose(saveRulesIfNotExist(recordType, tenantId, rules))
      .onComplete(ar -> {
        if (ar.failed()) {
          log.warn("saveDefaultRules:: Can not save rules for tenant {}", tenantId, ar.cause());
          promise.fail(ar.cause());
        } else {
          promise.complete();
        }
      });
  }

  private Future<JsonObject> updateRules(String rules, Record.RecordType recordType, String tenantId) {
    Promise<JsonObject> promise = Promise.promise();
    if (isValidJson(rules)) {
      MappingRuleCacheKey cacheKey = new MappingRuleCacheKey(tenantId, recordType);
      mappingRuleDao.update(new JsonObject(rules), recordType, tenantId)
        .onSuccess(updatedRules -> mappingRuleCache.put(cacheKey, updatedRules))
        .onComplete(promise);
    } else {
      String errorMessage = "Can not update rules in non-JSON format";
      log.warn(errorMessage);
      promise.fail(new BadRequestException(errorMessage));
    }
    return promise.future();
  }

  private Function<Optional<JsonObject>, Future<String>> saveRulesIfNotExist(Record.RecordType recordType,
                                                                             String tenantId, String defaultRules) {
    log.trace("saveRulesIfNotExist:: recordType {}, defaultRules {}, tenantId {}", recordType, defaultRules, tenantId);
    return existedRules -> {
      if (existedRules.isEmpty()) {
        return mappingRuleDao.save(new JsonObject(defaultRules), recordType, tenantId);
      } else {
        return Future.succeededFuture();
      }
    };
  }

  private Optional<String> receiveDefaultRules(Record.RecordType recordType) {
    Optional<String> optionalRules = Optional.empty();
    if (Record.RecordType.MARC_BIB == recordType) {
      optionalRules = readResourceFromPath(DEFAULT_BIB_RULES_PATH);
    } else if (Record.RecordType.MARC_HOLDING == recordType) {
      optionalRules = readResourceFromPath(DEFAULT_HOLDINGS_RULES_PATH);
    } else if (Record.RecordType.MARC_AUTHORITY == recordType) {
      optionalRules = readResourceFromPath(DEFAULT_AUTHORITY_RULES_PATH);
    }
    return optionalRules;
  }

  private void rejectUnsupportedType(Record.RecordType recordType, Promise<JsonObject> promise,
                                     boolean internalUpdate) {
    log.debug("rejectUnsupportedType:: recordType {}", recordType);
    if (recordType == Record.RecordType.MARC_AUTHORITY && !internalUpdate) {
      String errorMessage = "Can't edit MARC Authority default mapping rules";
      log.warn(errorMessage);
      promise.fail(new BadRequestException(errorMessage));
    } else {
      promise.complete(null);
    }
  }

  /**
   * Returns true if given String is valid JSON.
   *
   * @param json given string
   * @return true if given String is valid JSON, false if non-valid
   */
  private boolean isValidJson(String json) {
    try {
      new JsonObject(json);
      return true;
    } catch (Exception e) {
      log.warn("isValidJson:: The specified json is invalid", e);
      return false;
    }
  }

  /**
   * Returns Optional with found resource.
   *
   * @param path path to file from resources
   * @return optional with resource, empty if no file in resources
   */
  private Optional<String> readResourceFromPath(String path) {
    log.debug("readResourceFromPath:: path {}", path);
    URL url = Resources.getResource(path);
    try {
      return Optional.of(Resources.toString(url, DEFAULT_RULES_ENCODING));
    } catch (IOException e) {
      log.warn("readResourceFromPath:: Failed to get resource from path: '{}'", path, e);
      return Optional.empty();
    }
  }
}
