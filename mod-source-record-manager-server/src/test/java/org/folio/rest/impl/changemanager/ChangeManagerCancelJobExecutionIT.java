package org.folio.rest.impl.changemanager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dataimport.testsupport.kafka.KafkaRecordPredicates.valueContains;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_JOB_CANCELLED;
import static org.folio.rest.jaxrs.model.StatusDto.Status.CANCELLED;
import static org.folio.rest.jaxrs.model.StatusDto.Status.COMMITTED;
import static org.folio.rest.jaxrs.model.StatusDto.Status.ERROR;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import java.time.Duration;
import java.util.Date;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.JobExecution;
import org.folio.rest.jaxrs.model.StatusDto;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * REST tests of cancelling a job execution by deleting its records through the ChangeManager API.
 */
class ChangeManagerCancelJobExecutionIT extends ChangeManagerTestBase {

  private static final Duration NO_EVENT_PERIOD = Duration.ofSeconds(3);

  @DisplayName("should mark job execution as cancelled")
  @Test
  void shouldMarkJobExecutionAsCancelled() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();
    postRecordsSuccessfully(jobExecution.getId(), bibRawRecordsDtoWithTotal());

    // when
    var response = deleteRecords(jobExecution.getId());

    // then
    response.statusCode(HttpStatus.SC_NO_CONTENT);
    assertCancelled(jobExecution.getId());
    assertCancelledEventPublished(jobExecution.getId());
  }

  @DisplayName("should return not found on delete records when job execution does not exist")
  @Test
  void shouldReturnNotFoundOnDeleteRecords_whenJobExecutionDoesNotExist() {
    // when & then
    deleteRecords(UUID.randomUUID().toString()).statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @DisplayName("should mark job execution as cancelled when no source chunks exist")
  @Test
  void shouldMarkJobExecutionAsCancelled_whenNoSourceChunksExist() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();

    // when
    var response = deleteRecords(jobExecution.getId());

    // then
    response.statusCode(HttpStatus.SC_NO_CONTENT);
    assertCancelled(jobExecution.getId());
    assertCancelledEventPublished(jobExecution.getId());
  }

  @DisplayName("should return204 ok event when remove job execution with committed status")
  @Test
  void shouldReturn204OkEvent_whenRemoveJobExecutionWithCommittedStatus() {
    // given
    var jobExecution = initSingleJobExecutionWithMarcProfile();
    postRecordsSuccessfully(jobExecution.getId(), bibRawRecordsDtoWithTotal());
    putStatus(jobExecution.getId(), new StatusDto().withStatus(COMMITTED)).statusCode(HttpStatus.SC_OK);

    // when
    var response = deleteRecords(jobExecution.getId());

    // then
    response.statusCode(HttpStatus.SC_NO_CONTENT);
    getJobExecution(jobExecution.getId()).body("status", is(COMMITTED.value()));
    assertNoCancelledEvent(jobExecution.getId());
  }

  @DisplayName("should publish job cancelled event on delete records when snapshot update failed")
  @Test
  void shouldPublishJobCancelledEventOnDeleteRecords_whenSnapshotUpdateFailed() {
    // given
    var jobExecution = initSingleJobExecution();
    stubSnapshotUpdateFailure();
    assignJobProfile(jobExecution.getId(),
      marcJobProfileInfo(DEFAULT_INSTANCE_JOB_PROFILE_ID, "Create instance"));

    // when
    var response = deleteRecords(jobExecution.getId());

    // then
    response.statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR);
    // job status is currently set to ERROR if the snapshot status update fails
    getJobExecution(jobExecution.getId())
      .body("status", is(ERROR.value()))
      .body("errorStatus", is(JobExecution.ErrorStatus.SNAPSHOT_UPDATE_ERROR.value()))
      .body("completedDate", notNullValue(Date.class));
    assertCancelledEventPublished(jobExecution.getId());
  }

  private void assertCancelled(String jobExecutionId) {
    getJobExecution(jobExecutionId)
      .body("status", is(CANCELLED.value()))
      .body("completedDate", notNullValue(Date.class));
  }

  private void assertCancelledEventPublished(String jobExecutionId) {
    var event = awaitEvent(DI_JOB_CANCELLED, jobExecutionId);
    assertThat(event.getEventPayload()).isEqualTo(jobExecutionId);
    assertThat(event.getEventType()).isEqualTo(DI_JOB_CANCELLED.value());
  }

  private void assertNoCancelledEvent(String jobExecutionId) {
    var topic = formatToKafkaTopicName(DI_JOB_CANCELLED.value());
    try (var collector = newEventCollector(topic)) {
      collector.assertNoEvent(topic, valueContains(jobExecutionId), NO_EVENT_PERIOD);
    }
  }
}
