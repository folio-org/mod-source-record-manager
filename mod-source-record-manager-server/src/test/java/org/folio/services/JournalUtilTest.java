package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.from;
import static org.folio.services.JournalEventFixture.uuid;

import java.util.List;
import org.folio.rest.jaxrs.model.ErrorRecord;
import org.folio.rest.jaxrs.model.IncomingRecord;
import org.folio.rest.jaxrs.model.JournalRecord;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.RawRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.services.journal.JournalUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class JournalUtilTest {

  @Test
  @DisplayName("should build a completed parse journal record when the record has no error")
  void shouldBuildCompletedParseJournalRecord_whenRecordHasNoError() {
    // given
    var snapshotId = uuid();
    var record = marcBibRecord(snapshotId);

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByRecords(List.of(record));

    // then
    assertThat(journalRecords).hasSize(1);
    assertParseRecord(journalRecords.getFirst(), record, snapshotId, JournalRecord.ActionStatus.COMPLETED, null);
  }

  @Test
  @DisplayName("should build a failed parse journal record when the record has an error")
  void shouldBuildFailedParseJournalRecord_whenRecordHasError() {
    // given
    var snapshotId = uuid();
    var errorRecord = new ErrorRecord().withDescription("error");
    var record = marcBibRecord(snapshotId).withErrorRecord(errorRecord);

    // when
    var journalRecords = JournalUtil.buildJournalRecordsByRecords(List.of(record));

    // then
    assertThat(journalRecords).hasSize(1);
    assertParseRecord(journalRecords.getFirst(), record, snapshotId, JournalRecord.ActionStatus.ERROR,
      errorRecord.getDescription());
  }

  @Test
  @DisplayName("should build an incoming record from a parsed record")
  void shouldBuildIncomingRecord_whenRecordIsGiven() {
    // given
    var snapshotId = uuid();
    var record = marcBibRecord(snapshotId)
      .withRawRecord(new RawRecord().withContent("rawRecord"))
      .withParsedRecord(new ParsedRecord().withContent("parsedRecord"));

    // when
    var incomingRecords = JournalUtil.buildIncomingRecordsByRecords(List.of(record));

    // then
    assertThat(incomingRecords).hasSize(1);
    assertThat(incomingRecords.getFirst())
      .returns(record.getId(), from(IncomingRecord::getId))
      .returns(snapshotId, from(IncomingRecord::getJobExecutionId))
      .returns(record.getOrder(), from(IncomingRecord::getOrder))
      .returns("rawRecord", from(IncomingRecord::getRawRecordContent))
      .returns(IncomingRecord.RecordType.MARC_BIB, from(IncomingRecord::getRecordType))
      .returns("parsedRecord", from(IncomingRecord::getParsedRecordContent));
  }

  private static Record marcBibRecord(String snapshotId) {
    return new Record()
      .withId(uuid())
      .withSnapshotId(snapshotId)
      .withOrder(0)
      .withRecordType(Record.RecordType.MARC_BIB);
  }

  private static void assertParseRecord(JournalRecord actual, Record source, String snapshotId,
                                        JournalRecord.ActionStatus status, String error) {
    assertThat(actual.getId()).isNotBlank();
    assertThat(actual.getActionDate()).isNotNull();
    assertThat(actual)
      .returns(snapshotId, from(JournalRecord::getJobExecutionId))
      .returns(source.getId(), from(JournalRecord::getSourceId))
      .returns(source.getOrder(), from(JournalRecord::getSourceRecordOrder))
      .returns(JournalRecord.ActionType.PARSE, from(JournalRecord::getActionType))
      .returns(status, from(JournalRecord::getActionStatus))
      .returns(null, from(JournalRecord::getEntityType))
      .returns(error, from(JournalRecord::getError));
  }
}
