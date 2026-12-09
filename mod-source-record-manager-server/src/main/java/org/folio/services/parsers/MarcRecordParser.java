package org.folio.services.parsers;

import io.vertx.core.json.JsonObject;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import lombok.extern.log4j.Log4j2;
import org.folio.rest.jaxrs.model.RecordsMetadata;
import org.marc4j.MarcError;
import org.marc4j.MarcJsonWriter;
import org.marc4j.MarcReader;
import org.marc4j.MarcStreamReader;
import org.marc4j.marc.Record;

/**
 * Raw record parser implementation for MARC format. Use marc4j library
 */
@Log4j2
public final class MarcRecordParser implements RecordParser {

  private static final Charset DEFAULT_CHARSET = StandardCharsets.UTF_8;

  @Override
  public ParsedResult parseRecord(String rawRecord) {
    ParsedResult result = new ParsedResult();
    try {
      MarcReader reader =
        new MarcStreamReader(new ByteArrayInputStream(rawRecord.getBytes(DEFAULT_CHARSET)), DEFAULT_CHARSET.name());
      if (reader.hasNext()) {
        fillResult(result, reader.next());
        return result;
      } else {
        result.setParsedRecord(new JsonObject());
      }
    } catch (Exception e) {
      log.warn("parseRecord:: Error during parse MARC record from raw record", e);
      prepareResultWithError(result, Collections.singletonList(new JsonObject()
        .put("name", e.getClass().getName())
        .put("message", e.getMessage())));
    }
    return result;
  }

  @Override
  public RecordsMetadata.ContentType getParserFormat() {
    return RecordsMetadata.ContentType.MARC_RAW;
  }

  private void fillResult(ParsedResult result, Record record) {
    ByteArrayOutputStream os = new ByteArrayOutputStream();
    MarcJsonWriter writer = new MarcJsonWriter(os);
    List<MarcError> errorList = record.getErrors();
    if (errorList == null || errorList.isEmpty()) {
      writer.write(record);
      result.setParsedRecord(new JsonObject(os.toString()));
    } else {
      List<JsonObject> preparedErrors = new ArrayList<>();
      errorList.forEach(e -> preparedErrors.add(buildErrorObject(e)));
      prepareResultWithError(result, preparedErrors);
    }
  }

  /**
   * Build json representation of MarcRecord.
   *
   * @param error - MarcRecord
   * @return - JsonObject with error descriptions
   */
  private JsonObject buildErrorObject(MarcError error) {
    JsonObject errorJson = new JsonObject();
    errorJson.put("message", error.message);
    errorJson.put("curField", error.curField);
    errorJson.put("curSubfield", error.curSubfield);
    return errorJson;
  }
}
