package org.folio.verticle.consumers.errorhandlers;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RedeliveryPolicyTest {

  private final RedeliveryPolicy policy = new RedeliveryPolicy();

  @ParameterizedTest(name = "attemptsMade={0} -> delay={1}ms")
  @CsvSource({"0,1000", "1,2000", "2,4000", "5,32000", "6,60000", "14,60000", "15,60000", "100,60000"})
  @DisplayName("should double delay up to the cap when attempts made grows")
  void shouldDoubleDelayUpToCap_whenAttemptsMadeGrows(int attemptsMade, long expectedDelayMs) {
    // when
    long delay = policy.delayMs(attemptsMade);

    // then
    assertThat(delay).isEqualTo(expectedDelayMs);
  }

  @ParameterizedTest(name = "attemptsMade={0} -> exhausted={1}")
  @CsvSource({"0,false", "1,false", "14,false", "15,true", "100,true"})
  @DisplayName("should be exhausted when max retries reached")
  void shouldBeExhausted_whenMaxRetriesReached(int attemptsMade, boolean expectedExhausted) {
    // when
    boolean exhausted = policy.isExhausted(attemptsMade);

    // then
    assertThat(exhausted).isEqualTo(expectedExhausted);
  }

  @ParameterizedTest(name = "attemptsMade={0}")
  @CsvSource({"0", "1", "5", "100"})
  @DisplayName("should read attempts made from header when header is present")
  void shouldReadAttemptsMadeFromHeader_whenHeaderPresent(int attemptsMade) {
    // given
    Map<String, String> headers = Map.of(RedeliveryPolicy.RETRY_COUNT_HEADER, String.valueOf(attemptsMade));

    // when
    int result = policy.attemptsMade(headers);

    // then
    assertThat(result).isEqualTo(attemptsMade);
  }

  @ParameterizedTest(name = "attemptsMade={0}")
  @CsvSource({"0", "1", "5", "100"})
  @DisplayName("should write next attempt into headers when attempt is recorded")
  void shouldWriteNextAttemptIntoHeaders_whenAttemptRecorded(int attemptsMade) {
    // given
    Map<String, String> headers = new HashMap<>();

    // when
    policy.recordAttempt(headers, attemptsMade);

    // then
    assertThat(headers).containsEntry(RedeliveryPolicy.RETRY_COUNT_HEADER, String.valueOf(attemptsMade + 1));
  }
}
