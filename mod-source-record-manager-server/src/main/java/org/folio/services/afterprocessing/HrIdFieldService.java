package org.folio.services.afterprocessing;

import java.util.List;
import org.folio.rest.jaxrs.model.Record;

public interface HrIdFieldService {

  /**
   * Method move 001 field to 035.
   *
   * @param records - list of MARC records
   */
  void move001valueTo035Field(List<Record> records);
}
