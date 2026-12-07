package org.folio.dao.util;

import org.jspecify.annotations.NonNull;

public record SortField(String field, String order) {

  @NonNull
  @Override
  public String toString() {
    return String.format("%s %s", field, order);
  }
}
