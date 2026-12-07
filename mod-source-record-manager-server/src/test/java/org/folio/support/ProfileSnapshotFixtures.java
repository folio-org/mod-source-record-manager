package org.folio.support;

import static org.folio.rest.jaxrs.model.ActionProfile.Action.MODIFY;
import static org.folio.rest.jaxrs.model.MarcMappingDetail.Action.DELETE;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MAPPING_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MATCH_PROFILE;

import io.vertx.core.json.JsonObject;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.folio.MappingProfile;
import org.folio.MatchProfile;
import org.folio.rest.jaxrs.model.ActionProfile;
import org.folio.rest.jaxrs.model.EntityType;
import org.folio.rest.jaxrs.model.JobProfile;
import org.folio.rest.jaxrs.model.MappingDetail;
import org.folio.rest.jaxrs.model.MarcField;
import org.folio.rest.jaxrs.model.MarcMappingDetail;
import org.folio.rest.jaxrs.model.MarcSubfield;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.rest.jaxrs.model.ReactToType;

/**
 * Job profile snapshots served by the stubbed mod-di-converter-storage. Every instance holds its own
 * mutable objects, so tests get a fresh one each.
 */
public class ProfileSnapshotFixtures {

  public final JobProfile jobProfile = new JobProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create MARC Bibs")
    .withDataType(JobProfile.DataType.MARC);

  public final ActionProfile actionProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create MARC Bib")
    .withAction(ActionProfile.Action.CREATE)
    .withFolioRecord(ActionProfile.FolioRecord.INSTANCE);

  public final ActionProfile actionMarcHoldingsCreateProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create MARC-Holdings ")
    .withAction(ActionProfile.Action.CREATE)
    .withFolioRecord(ActionProfile.FolioRecord.HOLDINGS);

  public final MappingProfile marcHoldingsMappingProfile = new MappingProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create MARC-Holdings ")
    .withIncomingRecordType(EntityType.MARC_HOLDINGS)
    .withExistingRecordType(EntityType.HOLDINGS);

  public final MappingProfile marcInstanceMappingProfile = new MappingProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create MARC-Instance ")
    .withIncomingRecordType(EntityType.MARC_BIBLIOGRAPHIC)
    .withExistingRecordType(EntityType.INSTANCE);

  public final ActionProfile actionMarcAuthorityCreateProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create MARC-Holdings ")
    .withAction(ActionProfile.Action.CREATE)
    .withFolioRecord(ActionProfile.FolioRecord.AUTHORITY);

  public final ActionProfile createInvoiceActionProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create invoice")
    .withAction(ActionProfile.Action.CREATE)
    .withFolioRecord(ActionProfile.FolioRecord.INVOICE);

  public final ActionProfile modifyMarcBibActionProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Delete 999 field")
    .withAction(MODIFY)
    .withFolioRecord(ActionProfile.FolioRecord.MARC_BIBLIOGRAPHIC);

  public final MappingProfile modifyMarcBibMapping = new MappingProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Delete 999 field")
    .withIncomingRecordType(EntityType.MARC_BIBLIOGRAPHIC)
    .withExistingRecordType(EntityType.MARC_BIBLIOGRAPHIC)
    .withMappingDetails(new MappingDetail()
      .withMarcMappingOption(MappingDetail.MarcMappingOption.MODIFY)
      .withMarcMappingDetails(List.of(new MarcMappingDetail()
        .withAction(DELETE)
        .withField(new MarcField()
          .withField("999")
          .withIndicator1("*")
          .withIndicator2("*")
          .withSubfields(List.of(new MarcSubfield().withSubfield("*")))
        ))));

  public final ProfileSnapshotWrapper profileSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(jobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(jobProfile)
    .withChildSnapshotWrappers(Collections.singletonList(
      new ProfileSnapshotWrapper()
        .withProfileId(actionProfile.getId())
        .withContentType(ACTION_PROFILE)
        .withContent(actionProfile)
        .withChildSnapshotWrappers(Collections.singletonList(new ProfileSnapshotWrapper()
          .withProfileId(UUID.randomUUID().toString())
          .withContentType(MAPPING_PROFILE)
          .withContent(marcInstanceMappingProfile)
        ))));

  public final JobProfile orderJobProfile = new JobProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create Order")
    .withDataType(JobProfile.DataType.MARC);

  public final ActionProfile orderActionProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Create Order")
    .withAction(ActionProfile.Action.CREATE)
    .withFolioRecord(ActionProfile.FolioRecord.ORDER);
  public final ProfileSnapshotWrapper orderProfileSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(orderJobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(orderJobProfile)
    .withChildSnapshotWrappers(Collections.singletonList(
      new ProfileSnapshotWrapper()
        .withProfileId(orderActionProfile.getId())
        .withContentType(ACTION_PROFILE)
        .withContent(orderActionProfile)));

  public final ProfileSnapshotWrapper profileMarcHoldingsSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(jobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(jobProfile)
    .withChildSnapshotWrappers(Collections.singletonList(
      new ProfileSnapshotWrapper()
        .withProfileId(actionMarcHoldingsCreateProfile.getId())
        .withContentType(ACTION_PROFILE)
        .withContent(actionMarcHoldingsCreateProfile)
        .withChildSnapshotWrappers(List.of(new ProfileSnapshotWrapper()
          .withProfileId(marcHoldingsMappingProfile.getId())
          .withContentType(MAPPING_PROFILE)
          .withContent(marcHoldingsMappingProfile)))));

  public final ProfileSnapshotWrapper profileCreateMarcHoldingsSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(jobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(new JsonObject())
    .withChildSnapshotWrappers(Collections.singletonList(new ProfileSnapshotWrapper()
      .withProfileId(UUID.randomUUID().toString())
      .withContentType(ACTION_PROFILE)
      .withContent(actionMarcHoldingsCreateProfile)
      .withChildSnapshotWrappers(Collections.singletonList(new ProfileSnapshotWrapper()
        .withProfileId(UUID.randomUUID().toString())
        .withContentType(MAPPING_PROFILE)
        .withContent(marcHoldingsMappingProfile)))));

  public final ProfileSnapshotWrapper profileCreateMarcInstanceSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(jobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(new JsonObject())
    .withChildSnapshotWrappers(Collections.singletonList(new ProfileSnapshotWrapper()
      .withProfileId(UUID.randomUUID().toString())
      .withContentType(ACTION_PROFILE)
      .withReactTo(ReactToType.NON_MATCH)
      .withContent(actionProfile)
      .withChildSnapshotWrappers(Collections.singletonList(new ProfileSnapshotWrapper()
        .withProfileId(UUID.randomUUID().toString())
        .withContentType(MAPPING_PROFILE)
        .withContent(marcInstanceMappingProfile)
      ))));

  public final ProfileSnapshotWrapper profileModifyMarcAndCreateMarcInstanceSnapshotWrapperResponse =
    new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withProfileId(jobProfile.getId())
      .withContentType(JOB_PROFILE)
      .withContent(new JsonObject())
      .withChildSnapshotWrappers(List.of(
        new ProfileSnapshotWrapper()
          .withProfileId(UUID.randomUUID().toString())
          .withOrder(0)
          .withContentType(ACTION_PROFILE)
          .withContent(modifyMarcBibActionProfile)
          .withChildSnapshotWrappers(List.of(new ProfileSnapshotWrapper()
            .withProfileId(UUID.randomUUID().toString())
            .withContentType(MAPPING_PROFILE)
            .withContent(modifyMarcBibMapping))),
        new ProfileSnapshotWrapper()
          .withProfileId(UUID.randomUUID().toString())
          .withOrder(1)
          .withContentType(ACTION_PROFILE)
          .withContent(actionProfile)
          .withChildSnapshotWrappers(List.of(new ProfileSnapshotWrapper()
            .withProfileId(UUID.randomUUID().toString())
            .withContentType(MAPPING_PROFILE)
            .withContent(marcInstanceMappingProfile)
          ))));

  public final ProfileSnapshotWrapper profileMarcAuthoritySnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(jobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(jobProfile)
    .withChildSnapshotWrappers(Collections.singletonList(
      new ProfileSnapshotWrapper()
        .withProfileId(actionMarcAuthorityCreateProfile.getId())
        .withContentType(ACTION_PROFILE)
        .withContent(actionMarcAuthorityCreateProfile)));

  public final ProfileSnapshotWrapper createInvoiceProfileSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(jobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(jobProfile)
    .withChildSnapshotWrappers(Collections.singletonList(
      new ProfileSnapshotWrapper()
        .withProfileId(createInvoiceActionProfile.getId())
        .withContentType(ACTION_PROFILE)
        .withContent(createInvoiceActionProfile)));

  public final JobProfile updateJobProfile = new JobProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Update MARC Bibs")
    .withDataType(JobProfile.DataType.MARC);

  public final ActionProfile updateActionProfile = new ActionProfile()
    .withId(UUID.randomUUID().toString())
    .withName("Update MARC Bib")
    .withAction(ActionProfile.Action.UPDATE)
    .withFolioRecord(ActionProfile.FolioRecord.INSTANCE);

  public final ProfileSnapshotWrapper updateProfileSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(updateJobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(updateJobProfile)
    .withChildSnapshotWrappers(Collections.singletonList(
      new ProfileSnapshotWrapper()
        .withProfileId(updateActionProfile.getId())
        .withContentType(ACTION_PROFILE)
        .withContent(updateActionProfile)));

  public final MatchProfile matchProfileMarcAuthorityToMarcAuthority =
    new MatchProfile()
      .withIncomingRecordType(EntityType.MARC_AUTHORITY)
      .withExistingRecordType(EntityType.MARC_AUTHORITY);

  public final ProfileSnapshotWrapper matchProfileSnapshotWrapperResponse = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withProfileId(updateJobProfile.getId())
    .withContentType(JOB_PROFILE)
    .withContent(updateJobProfile)
    .withChildSnapshotWrappers(Collections.singletonList(
      new ProfileSnapshotWrapper()
        .withContentType(MATCH_PROFILE)
        .withContent(matchProfileMarcAuthorityToMarcAuthority)));
}
