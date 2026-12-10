package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DistributionKeyGeneratorTest {

  @Test
  @DisplayName("should cycle keys within the configured range")
  void shouldCycleKeysWithinConfiguredRange() {
    // given
    var generator = new DistributionKeyGenerator(3);

    // when
    var keys = new String[] {generator.next(), generator.next(), generator.next(), generator.next()};

    // then
    assertThat(keys).containsExactly("1", "2", "0", "1");
  }
}
