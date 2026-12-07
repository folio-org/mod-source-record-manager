package org.folio.services.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import org.folio.services.exceptions.RecordsPublishingException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class EventHandlingUtilTest {

  @DisplayName("should construct module name with version")
  @Test
  void shouldConstructModuleNameWithVersion() {
    // when
    var moduleName = EventHandlingUtil.constructModuleName();

    // then
    assertThat(moduleName).matches("mod-source-record-manager-\\d.+");
  }

  @DisplayName("should fail with original cause when payload has no records")
  @Test
  void shouldFailWithOriginalCause_whenPayloadHasNoRecords() {
    // given
    var runtimeException = new RuntimeException("foo");

    // when
    var future = EventHandlingUtil.handleKafkaPublishingErrors("{}", null, null, runtimeException);

    // then
    assertThat(future.cause()).isEqualTo(runtimeException);
  }

  @DisplayName("should fail with failed records when payload contains records")
  @Test
  void shouldFailWithFailedRecords_whenPayloadContainsRecords() {
    // given
    var payload = """
      { "records": [
          { "id": "4c64addc-1066-40ca-b287-1593ae41e33f" }
        ]
      }
      """;
    var runtimeException = new RuntimeException("bar");

    // when
    var future = EventHandlingUtil.handleKafkaPublishingErrors(payload, null, null, runtimeException);

    // then
    assertThat(future.cause())
      .asInstanceOf(type(RecordsPublishingException.class))
      .satisfies(e -> {
        assertThat(e.getMessage()).isEqualTo("bar");
        assertThat(e.getFailedRecords().getFirst().getId()).isEqualTo("4c64addc-1066-40ca-b287-1593ae41e33f");
      });
  }
}
