package org.folio.dao.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Date;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DbUtilTest {

  @Test
  @DisplayName("should read epoch millis when created date is stored as a number")
  void shouldReadEpochMillis_whenCreatedDateStoredAsNumber() {
    // when
    Date date = DbUtil.toDate(1_700_000_000_000L);

    // then
    assertThat(date).isEqualTo(new Date(1_700_000_000_000L));
  }

  @Test
  @DisplayName("should read ISO instant when created date is stored as a string")
  void shouldReadIsoInstant_whenCreatedDateStoredAsString() {
    // when
    Date date = DbUtil.toDate("2023-11-14T22:13:20Z");

    // then
    assertThat(date).isEqualTo(new Date(1_700_000_000_000L));
  }
}
