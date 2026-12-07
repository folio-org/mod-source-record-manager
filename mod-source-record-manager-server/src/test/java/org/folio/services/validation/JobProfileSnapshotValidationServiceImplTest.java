package org.folio.services.validation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MAPPING_PROFILE;

import io.vertx.core.json.JsonObject;
import java.util.List;
import org.folio.rest.jaxrs.model.ActionProfile;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.JobProfile;
import org.folio.rest.jaxrs.model.MappingProfile;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.Record;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class JobProfileSnapshotValidationServiceImplTest {

  private final JobProfile jobProfile = new JobProfile()
    .withDataType(JobProfile.DataType.MARC);

  private final ActionProfile actionProfile = new ActionProfile()
    .withName("Create Marc holdings")
    .withAction(ActionProfile.Action.CREATE)
    .withFolioRecord(ActionProfile.FolioRecord.HOLDINGS);

  private final MappingProfile mappingProfile = new MappingProfile()
    .withIncomingRecordType(EntityType.MARC_HOLDINGS)
    .withExistingRecordType(EntityType.HOLDINGS);

  private final ProfileSnapshotWrapper createMarcHoldingsJobProfileSnapshot = new ProfileSnapshotWrapper()
    .withContentType(JOB_PROFILE)
    .withContent(jobProfile)
    .withChildSnapshotWrappers(List.of(new ProfileSnapshotWrapper()
      .withContentType(ACTION_PROFILE)
      .withContent(JsonObject.mapFrom(actionProfile).getMap())
      .withChildSnapshotWrappers(List.of(new ProfileSnapshotWrapper()
        .withContentType(MAPPING_PROFILE)
        .withContent(JsonObject.mapFrom(mappingProfile).getMap())
      ))
    ));

  private final JobProfileSnapshotValidationServiceImpl jobProfileValidationService =
    new JobProfileSnapshotValidationServiceImpl();

  @DisplayName("should check compatibility of MARC holdings job profile with record type")
  @ParameterizedTest(name = "{0} -> {1}")
  @CsvSource({"MARC_BIB, false", "MARC_HOLDING, true"})
  void shouldReturnCompatibility_whenRecordTypeIsChecked(Record.RecordType recordType, boolean expected) {
    // when
    boolean isCompatible = jobProfileValidationService
      .isJobProfileCompatibleWithRecordType(createMarcHoldingsJobProfileSnapshot, recordType);

    // then
    assertThat(isCompatible).isEqualTo(expected);
  }
}
