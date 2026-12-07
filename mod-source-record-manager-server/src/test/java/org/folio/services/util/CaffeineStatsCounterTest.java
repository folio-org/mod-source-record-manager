package org.folio.services.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.micrometer.core.instrument.Tag;
import io.vertx.core.Vertx;
import java.util.Collections;
import org.folio.okapi.common.MetricsUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

class CaffeineStatsCounterTest {

  private final String cacheName = "testCache";
  private final Iterable<Tag> tags = Collections.emptyList();
  private CaffeineStatsCounter statsCounter;

  @BeforeEach
  void setUp() {
    // Setup MetricsUtil and mock counters
    System.setProperty("vertx.metrics.options.enabled", "true");
    System.setProperty("jmxMetricsOptions", "{\"domain\":\"org.folio\"}");
    if (!MetricsUtil.isEnabled()) {
      MetricsUtil.init(Vertx.builder());
    }

    statsCounter = new CaffeineStatsCounter(cacheName, tags);
  }

  @DisplayName("should throw exception when metrics are not enabled")
  @Test
  void shouldThrowException_whenMetricsAreNotEnabled() {
    // given
    try (MockedStatic<MetricsUtil> mockedStatic = Mockito.mockStatic(MetricsUtil.class)) {
      mockedStatic.when(MetricsUtil::isEnabled).thenReturn(false);

      // when // then
      assertThatThrownBy(() -> new CaffeineStatsCounter(cacheName, tags))
        .isInstanceOf(RuntimeException.class);
    }
  }

  @DisplayName("should increase hit count when hits are recorded")
  @Test
  void shouldIncreaseHitCount_whenHitsRecorded() {
    // given
    CacheStats beforeSnapshot = statsCounter.snapshot();

    // when
    statsCounter.recordHits(1);

    // then
    CacheStats difference = statsCounter.snapshot().minus(beforeSnapshot);
    assertThat(difference.hitCount()).isEqualTo(1);
  }

  @DisplayName("should increase miss count when misses are recorded")
  @Test
  void shouldIncreaseMissCount_whenMissesRecorded() {
    // given
    CacheStats beforeSnapshot = statsCounter.snapshot();

    // when
    statsCounter.recordMisses(1);

    // then
    CacheStats difference = statsCounter.snapshot().minus(beforeSnapshot);
    assertThat(difference.missCount()).isEqualTo(1);
  }

  @DisplayName("should increase load success stats when successful load is recorded")
  @Test
  void shouldIncreaseLoadSuccessStats_whenLoadSuccessRecorded() {
    // given
    CacheStats beforeSnapshot = statsCounter.snapshot();

    // when
    statsCounter.recordLoadSuccess(10);

    // then
    CacheStats difference = statsCounter.snapshot().minus(beforeSnapshot);
    assertThat(difference.loadSuccessCount()).isEqualTo(1);
    assertThat(difference.totalLoadTime()).isEqualTo(10);
  }

  @DisplayName("should increase load failure stats when failed load is recorded")
  @Test
  void shouldIncreaseLoadFailureStats_whenLoadFailureRecorded() {
    // given
    CacheStats beforeSnapshot = statsCounter.snapshot();

    // when
    statsCounter.recordLoadFailure(10);

    // then
    CacheStats difference = statsCounter.snapshot().minus(beforeSnapshot);
    assertThat(difference.loadFailureCount()).isEqualTo(1);
    assertThat(difference.totalLoadTime()).isEqualTo(10);
  }

  @DisplayName("should increase eviction stats when eviction is recorded")
  @Test
  void shouldIncreaseEvictionStats_whenEvictionRecorded() {
    // given
    CacheStats beforeSnapshot = statsCounter.snapshot();

    // when
    statsCounter.recordEviction(1, RemovalCause.EXPIRED);

    // then
    CacheStats difference = statsCounter.snapshot().minus(beforeSnapshot);
    assertThat(difference.evictionWeight()).isEqualTo(1);
    assertThat(difference.evictionCount()).isEqualTo(1);
  }
}
