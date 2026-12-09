package org.folio.support;

import static java.util.Map.entry;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.util.Map;

/**
 * Empty reference-data responses of the modules queried while mapping parameters are collected.
 */
public final class ReferenceDataStubs {

  public static final String IDENTIFIER_TYPES_URL = "/identifier-types?limit=1000";
  public static final String AUTHORITY_IDENTIFIER_TYPES_URL = "/authority-identifier-types?limit=1000";
  public static final String INSTANCE_TYPES_URL = "/instance-types?limit=1000";
  public static final String CLASSIFICATION_TYPES_URL = "/classification-types?limit=1000";
  public static final String ELECTRONIC_ACCESS_URL = "/electronic-access-relationships?limit=1000";
  public static final String INSTANCE_FORMATS_URL = "/instance-formats?limit=1000";
  public static final String CONTRIBUTOR_NAME_TYPES_URL = "/contributor-name-types?limit=1000";
  public static final String CONTRIBUTOR_TYPES_URL = "/contributor-types?limit=1000";
  public static final String INSTANCE_NOTE_TYPES_URL = "/instance-note-types?limit=1000";
  public static final String INSTANCE_ALTERNATIVE_TITLE_TYPES_URL = "/alternative-title-types?limit=1000";
  public static final String MODE_OF_ISSUANCE_TYPES_URL = "/modes-of-issuance?limit=1000";
  public static final String INSTANCE_STATUSES_URL = "/instance-statuses?limit=1000";
  public static final String NATURE_OF_CONTENT_TERMS_URL = "/nature-of-content-terms?limit=1000";
  public static final String INSTANCE_RELATIONSHIP_TYPES_URL = "/instance-relationship-types?limit=1000";
  public static final String HOLDINGS_TYPES_URL = "/holdings-types?limit=1000";
  public static final String HOLDINGS_NOTE_TYPES_URL = "/holdings-note-types?limit=1000";
  public static final String ILL_POLICIES_URL = "/ill-policies?limit=1000";
  public static final String CALL_NUMBER_TYPES_URL = "/call-number-types?limit=1000";
  public static final String STATISTICAL_CODES_URL = "/statistical-codes?limit=1000";
  public static final String STATISTICAL_CODE_TYPES_URL = "/statistical-code-types?limit=1000";
  public static final String LOCATIONS_URL = "/locations?limit=1000";
  public static final String MATERIAL_TYPES_URL = "/material-types?limit=1000";
  public static final String ITEM_DAMAGED_STATUSES_URL = "/item-damaged-statuses?limit=1000";
  public static final String LOAN_TYPES_URL = "/loan-types?limit=1000";
  public static final String ITEM_NOTE_TYPES_URL = "/item-note-types?limit=1000";
  public static final String AUTHORITY_NOTE_TYPES_URL = "/authority-note-types?limit=1000";
  public static final String AUTHORITY_SOURCE_FILES_URL = "/authority-source-files?limit=1000";
  public static final String SUBJECT_SOURCES_URL = "/subject-sources?limit=1000";
  public static final String SUBJECT_TYPES_URL = "/subject-types?limit=1000";
  public static final String INSTANCE_DATE_TYPES_URL = "/instance-date-types?limit=1000";
  public static final String FIELD_PROTECTION_SETTINGS_URL = "/field-protection-settings/marc?limit=1000";
  public static final String TENANT_TIME_ZONE_SETTINGS_URL = "/locale";

  /**
   * JSON response body per exact request URL.
   */
  public static final Map<String, String> RESPONSES = Map.ofEntries(
    entry(IDENTIFIER_TYPES_URL, emptyCollection("identifierTypes")),
    entry(AUTHORITY_IDENTIFIER_TYPES_URL, emptyCollection("identifierTypes")),
    entry(INSTANCE_TYPES_URL, emptyCollection("instanceTypes")),
    entry(CLASSIFICATION_TYPES_URL, emptyCollection("classificationTypes")),
    entry(ELECTRONIC_ACCESS_URL, emptyCollection("electronicAccessRelationships")),
    entry(INSTANCE_FORMATS_URL, emptyCollection("instanceFormats")),
    entry(CONTRIBUTOR_NAME_TYPES_URL, emptyCollection("contributorNameTypes")),
    entry(CONTRIBUTOR_TYPES_URL, emptyCollection("contributorTypes")),
    entry(INSTANCE_NOTE_TYPES_URL, emptyCollection("instanceNoteTypes")),
    entry(INSTANCE_ALTERNATIVE_TITLE_TYPES_URL, emptyCollection("alternativeTitleTypes")),
    entry(MODE_OF_ISSUANCE_TYPES_URL, emptyCollection("issuanceModes")),
    entry(INSTANCE_STATUSES_URL, emptyCollection("instanceStatuses")),
    entry(NATURE_OF_CONTENT_TERMS_URL, emptyCollection("natureOfContentTerms")),
    entry(INSTANCE_RELATIONSHIP_TYPES_URL, emptyCollection("instanceRelationshipTypes")),
    entry(HOLDINGS_TYPES_URL, emptyCollection("holdingsTypes")),
    entry(HOLDINGS_NOTE_TYPES_URL, emptyCollection("holdingsNoteTypes")),
    entry(ILL_POLICIES_URL, emptyCollection("illPolicies")),
    entry(CALL_NUMBER_TYPES_URL, emptyCollection("callNumberTypes")),
    entry(STATISTICAL_CODES_URL, emptyCollection("statisticalCodes")),
    entry(STATISTICAL_CODE_TYPES_URL, emptyCollection("statisticalCodeTypes")),
    entry(LOCATIONS_URL, emptyCollection("locations")),
    entry(MATERIAL_TYPES_URL, emptyCollection("mtypes")),
    entry(ITEM_DAMAGED_STATUSES_URL, emptyCollection("itemDamageStatuses")),
    entry(LOAN_TYPES_URL, emptyCollection("loantypes")),
    entry(ITEM_NOTE_TYPES_URL, emptyCollection("itemNoteTypes")),
    entry(AUTHORITY_NOTE_TYPES_URL, emptyCollection("authorityNoteTypes")),
    entry(AUTHORITY_SOURCE_FILES_URL, emptyCollection("authoritySourceFiles")),
    entry(SUBJECT_SOURCES_URL, emptyCollection("subjectSources")),
    entry(SUBJECT_TYPES_URL, emptyCollection("subjectTypes")),
    entry(INSTANCE_DATE_TYPES_URL, emptyCollection("instanceDateTypes")),
    entry(FIELD_PROTECTION_SETTINGS_URL, emptyCollection("marcFieldProtectionSettings")),
    entry(TENANT_TIME_ZONE_SETTINGS_URL, new JsonObject().put("timezone", "UTC").encode()));

  private ReferenceDataStubs() {
    throw new UnsupportedOperationException("Cannot instantiate utility class.");
  }

  private static String emptyCollection(String arrayName) {
    return new JsonObject().put(arrayName, new JsonArray()).encode();
  }
}
