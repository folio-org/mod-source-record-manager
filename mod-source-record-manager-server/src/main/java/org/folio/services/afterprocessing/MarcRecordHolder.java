package org.folio.services.afterprocessing;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import lombok.extern.log4j.Log4j2;
import org.folio.dataimport.util.marc.MarcContentCodec;
import org.folio.dataimport.util.marc.MarcContentException;
import org.folio.dataimport.util.marc.MarcContentHolder;
import org.folio.dataimport.util.marc.MarcFieldEditor;
import org.folio.dataimport.util.marc.MarcJsonFieldOrderer;
import org.folio.dataimport.util.marc.MarcRecordEditor;
import org.folio.rest.jaxrs.model.Record;
import org.marc4j.marc.DataField;

/**
 * Lets the shared {@link MarcRecordEditor} work with the {@link Record} of this module, and adds the two
 * operations the library does not provide as is.
 */
@Log4j2
public record MarcRecordHolder(Record folioRecord) implements MarcContentHolder {

  /**
   * Adds subfields to the field with indicators {@code ff}, creating the field if needed, and keeps the field
   * order of the original content. The record is written back once, however many subfields are added.
   *
   * @param subfields subfield values by code, added in iteration order
   * @return true if the record was updated
   */
  public static boolean addSubfieldsPreservingOrder(Record folioRecord, String tag, Map<Character, String> subfields) {
    var holder = new MarcRecordHolder(folioRecord);
    var originalContent = holder.getMarcContent();
    var marcRecord = MarcRecordEditor.computeMarcRecord(holder);
    if (marcRecord == null) {
      return false;
    }
    try {
      subfields.forEach((code, value) -> MarcFieldEditor.addSubfieldToField(marcRecord, tag, code, value));
      if (!MarcRecordEditor.recalculateAndWriteBack(holder, marcRecord)) {
        return false;
      }
    } catch (Exception e) {
      log.warn("addSubfieldsPreservingOrder:: Failed to add subfields to field {} of record {}",
        tag, holder.getRecordId(), e);
      return false;
    }
    try {
      holder.setMarcContent(MarcJsonFieldOrderer.reorderFields(
        MarcContentCodec.canonicalize(originalContent), (String) holder.getMarcContent()));
    } catch (MarcContentException e) {
      log.warn("addSubfieldsPreservingOrder:: Failed to restore field order of record {}", holder.getRecordId(), e);
    }
    return true;
  }

  /**
   * Applies {@code modification} to every data field having one of the {@code tags}.
   *
   * @return true if the record was parsed and written back
   */
  public static boolean modifyDataFields(Record folioRecord, List<String> tags, Consumer<DataField> modification) {
    var holder = new MarcRecordHolder(folioRecord);
    var marcRecord = MarcRecordEditor.computeMarcRecord(holder);
    if (marcRecord == null) {
      return false;
    }
    marcRecord.getDataFields().stream()
      .filter(dataField -> tags.contains(dataField.getTag()))
      .forEach(modification);
    return MarcRecordEditor.recalculateAndWriteBack(holder, marcRecord);
  }

  @Override
  public Object getMarcContent() {
    if (folioRecord == null || folioRecord.getParsedRecord() == null) {
      return null;
    }
    return folioRecord.getParsedRecord().getContent();
  }

  @Override
  public void setMarcContent(String content) {
    folioRecord.getParsedRecord().setContent(content);
  }

  @Override
  public String getRecordId() {
    return folioRecord == null ? null : folioRecord.getId();
  }
}
