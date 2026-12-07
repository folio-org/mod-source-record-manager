package org.folio.services.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.MAPPING_PROFILE;

import io.vertx.core.json.JsonObject;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import org.folio.MappingProfile;
import org.folio.rest.jaxrs.model.MappingDetail;
import org.folio.rest.jaxrs.model.MarcField;
import org.folio.rest.jaxrs.model.MarcMappingDetail;
import org.folio.rest.jaxrs.model.MarcSubfield;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class ProfileSnapshotUtilTest {

  private static final String TAG_999 = "999";
  private static final String WILDCARD = "*";

  @DisplayName("should return true when mapping profile contains delete 999 field detail")
  @Test
  void shouldReturnTrue_whenMappingProfileDeletes999Field() {
    // given
    ProfileSnapshotWrapper actionWrapper = actionWrapperWith(
      mappingWrapper(modifyMarcMappingProfileWith(delete999FieldMarcMappingDetail())));

    // when
    var result = ProfileSnapshotUtil.containsDelete999FieldMappingDetail(actionWrapper);

    // then
    assertThat(result).isTrue();
  }

  @DisplayName("should return false when there are no mapping profile children")
  @Test
  void shouldReturnFalse_whenNoMappingProfileChildren() {
    // given
    ProfileSnapshotWrapper actionWrapper = new ProfileSnapshotWrapper()
      .withContentType(ACTION_PROFILE)
      .withChildSnapshotWrappers(Collections.emptyList());

    // when
    var result = ProfileSnapshotUtil.containsDelete999FieldMappingDetail(actionWrapper);

    // then
    assertThat(result).isFalse();
  }

  @DisplayName("should return false when MARC mapping option is not modify")
  @Test
  void shouldReturnFalse_whenMarcMappingOptionIsNotModify() {
    // given
    MappingProfile mappingProfile = new MappingProfile()
      .withMappingDetails(new MappingDetail()
        .withMarcMappingOption(MappingDetail.MarcMappingOption.UPDATE)
        .withMarcMappingDetails(List.of(delete999FieldMarcMappingDetail())));
    ProfileSnapshotWrapper actionWrapper = actionWrapperWith(mappingWrapper(mappingProfile));

    // when
    var result = ProfileSnapshotUtil.containsDelete999FieldMappingDetail(actionWrapper);

    // then
    assertThat(result).isFalse();
  }

  @DisplayName("should return false when MARC mapping details are null")
  @Test
  void shouldReturnFalse_whenMarcMappingDetailsAreNull() {
    // given
    MappingProfile mappingProfile = new MappingProfile()
      .withMappingDetails(new MappingDetail()
        .withMarcMappingOption(MappingDetail.MarcMappingOption.MODIFY)
        .withMarcMappingDetails(null));
    ProfileSnapshotWrapper actionWrapper = actionWrapperWith(mappingWrapper(mappingProfile));

    // when
    var result = ProfileSnapshotUtil.containsDelete999FieldMappingDetail(actionWrapper);

    // then
    assertThat(result).isFalse();
  }

  @DisplayName("should return true when details contain delete 999 wildcard detail")
  @Test
  void shouldReturnTrue_whenDetailsContainDelete999Wildcard() {
    // given
    List<MarcMappingDetail> details = List.of(delete999FieldMarcMappingDetail());

    // when
    var result = ProfileSnapshotUtil.containsDelete999FieldMarcMappingDetail(details);

    // then
    assertThat(result).isTrue();
  }

  @DisplayName("should return false when details list is empty")
  @Test
  void shouldReturnFalse_whenDetailsAreEmpty() {
    // given
    List<MarcMappingDetail> details = Collections.emptyList();

    // when
    var result = ProfileSnapshotUtil.containsDelete999FieldMarcMappingDetail(details);

    // then
    assertThat(result).isFalse();
  }

  @DisplayName("should return false when detail does not delete the whole 999 field")
  @ParameterizedTest(name = "{0}")
  @MethodSource("notDelete999Details")
  void shouldReturnFalse_whenDetailDoesNotDelete999Field(MarcMappingDetail detail) {
    // when
    var result = ProfileSnapshotUtil.containsDelete999FieldMarcMappingDetail(List.of(detail));

    // then
    assertThat(result).isFalse();
  }

  private static Stream<Named<MarcMappingDetail>> notDelete999Details() {
    return Stream.of(
      Named.of("action is not delete",
        detail(MarcMappingDetail.Action.ADD, field(TAG_999, WILDCARD, WILDCARD, WILDCARD))),
      Named.of("field is null", detail(MarcMappingDetail.Action.DELETE, null)),
      Named.of("tag is not 999", detail(MarcMappingDetail.Action.DELETE, field("900", WILDCARD, WILDCARD, WILDCARD))),
      Named.of("indicator1 is not wildcard",
        detail(MarcMappingDetail.Action.DELETE, field(TAG_999, "1", WILDCARD, WILDCARD))),
      Named.of("indicator2 is not wildcard",
        detail(MarcMappingDetail.Action.DELETE, field(TAG_999, WILDCARD, "1", WILDCARD))),
      Named.of("subfield is not wildcard",
        detail(MarcMappingDetail.Action.DELETE, field(TAG_999, WILDCARD, WILDCARD, "a"))));
  }

  private ProfileSnapshotWrapper actionWrapperWith(ProfileSnapshotWrapper children) {
    return new ProfileSnapshotWrapper()
      .withContentType(ACTION_PROFILE)
      .withChildSnapshotWrappers(List.of(children));
  }

  private ProfileSnapshotWrapper mappingWrapper(MappingProfile mappingProfile) {
    return new ProfileSnapshotWrapper()
      .withContentType(MAPPING_PROFILE)
      .withContent(JsonObject.mapFrom(mappingProfile).getMap());
  }

  private MappingProfile modifyMarcMappingProfileWith(MarcMappingDetail details) {
    return new MappingProfile()
      .withMappingDetails(new MappingDetail()
        .withMarcMappingOption(MappingDetail.MarcMappingOption.MODIFY)
        .withMarcMappingDetails(List.of(details)));
  }

  private static MarcMappingDetail delete999FieldMarcMappingDetail() {
    return detail(MarcMappingDetail.Action.DELETE, field(TAG_999, WILDCARD, WILDCARD, WILDCARD));
  }

  private static MarcMappingDetail detail(MarcMappingDetail.Action action, MarcField field) {
    return new MarcMappingDetail()
      .withAction(action)
      .withField(field);
  }

  private static MarcField field(String tag, String indicator1, String indicator2, String subfield) {
    return new MarcField()
      .withField(tag)
      .withIndicator1(indicator1)
      .withIndicator2(indicator2)
      .withSubfields(List.of(new MarcSubfield().withSubfield(subfield)));
  }
}
