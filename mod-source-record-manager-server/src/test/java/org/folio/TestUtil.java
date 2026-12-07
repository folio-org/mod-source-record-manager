package org.folio;

import static org.folio.dataimport.util.marc.MarcConstants.FIELD_999;

import io.vertx.core.json.JsonObject;
import java.util.List;

/**
 * Util class contains helper methods for unit testing needs.
 */
public final class TestUtil {

  public static boolean recordsHaveSameOrder(String baseContent, String newContent) {
    var baseFields = fieldsWithout999(baseContent);
    return fieldsWithout999(newContent).stream().allMatch(baseFields::contains);
  }

  private static List<JsonObject> fieldsWithout999(String content) {
    return new JsonObject(content).getJsonArray("fields").stream()
      .map(JsonObject.class::cast)
      .filter(field -> !field.containsKey(FIELD_999))
      .toList();
  }
}
