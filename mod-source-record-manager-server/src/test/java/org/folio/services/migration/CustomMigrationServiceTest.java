package org.folio.services.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import java.util.List;
import java.util.UUID;
import org.folio.dao.RuleMigrationChangeLogDao;
import org.folio.services.migration.impl.AuthorityMappingNameSubjectMetadataCustomMigration;
import org.folio.services.migration.impl.AuthorityRestoreAllRulesCustomMigration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CustomMigrationServiceTest {

  private static final String TENANT_ID = "test";
  private static final UUID AUTHORITY_SUBJECT_METADATA_MIGRATION_ID = UUID.randomUUID();
  private static final UUID AUTHORITY_RESTORE_MIGRATION_ID = UUID.randomUUID();

  @Mock
  private RuleMigrationChangeLogDao ruleMigrationChangeLogDao;

  @Mock
  private AuthorityRestoreAllRulesCustomMigration authorityRestoreMigration;

  @Mock
  private AuthorityMappingNameSubjectMetadataCustomMigration authoritySubjectMigration;

  private CustomMigrationService service;

  @BeforeEach
  void setUp() {
    when(authorityRestoreMigration.getOrder()).thenReturn(2);
    when(authoritySubjectMigration.getOrder()).thenReturn(1);

    when(authorityRestoreMigration.getMigrationId()).thenReturn(AUTHORITY_RESTORE_MIGRATION_ID);
    when(authoritySubjectMigration.getMigrationId()).thenReturn(AUTHORITY_SUBJECT_METADATA_MIGRATION_ID);

    when(authorityRestoreMigration.getDescription()).thenReturn("Authority rules restore");
    when(authoritySubjectMigration.getDescription()).thenReturn("Authority subject metadata update");
    service = new CustomMigrationService(
      List.of(authoritySubjectMigration, authorityRestoreMigration), ruleMigrationChangeLogDao);
  }

  @DisplayName("should run and log all migrations in order when none is applied")
  @Test
  void shouldRunMigrationsInOrder_whenNoneApplied() {
    // given
    givenAppliedMigrations();
    givenMigrationSucceeds(authoritySubjectMigration);
    givenMigrationSucceeds(authorityRestoreMigration);
    givenSaveSucceeds();

    // when
    var result = service.doCustomMigrations(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    InOrder inOrder = inOrder(authoritySubjectMigration, authorityRestoreMigration);
    inOrder.verify(authoritySubjectMigration).migrate(TENANT_ID);
    inOrder.verify(authorityRestoreMigration).migrate(TENANT_ID);
    verify(ruleMigrationChangeLogDao).getMigrationIds(TENANT_ID);
    verify(ruleMigrationChangeLogDao).save(authorityRestoreMigration, TENANT_ID);
    verify(ruleMigrationChangeLogDao).save(authoritySubjectMigration, TENANT_ID);
  }

  @DisplayName("should run only new migrations when some are already applied")
  @Test
  void shouldRunOnlyNewMigrations_whenSomeAlreadyApplied() {
    // given
    givenAppliedMigrations(AUTHORITY_RESTORE_MIGRATION_ID);
    givenMigrationSucceeds(authoritySubjectMigration);
    givenSaveSucceeds();

    // when
    var result = service.doCustomMigrations(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(authoritySubjectMigration).migrate(TENANT_ID);
    verify(ruleMigrationChangeLogDao).save(authoritySubjectMigration, TENANT_ID);
    verify(authorityRestoreMigration, never()).migrate(TENANT_ID);
    verify(ruleMigrationChangeLogDao, never()).save(authorityRestoreMigration, TENANT_ID);
  }

  @DisplayName("should skip all migrations when all are already applied")
  @Test
  void shouldSkipAllMigrations_whenAllAlreadyApplied() {
    // given
    givenAppliedMigrations(AUTHORITY_RESTORE_MIGRATION_ID, AUTHORITY_SUBJECT_METADATA_MIGRATION_ID);

    // when
    var result = service.doCustomMigrations(TENANT_ID);

    // then
    assertThat(result.succeeded()).isTrue();
    verify(authorityRestoreMigration, never()).migrate(TENANT_ID);
    verify(authoritySubjectMigration, never()).migrate(TENANT_ID);
    verify(ruleMigrationChangeLogDao, never()).save(authoritySubjectMigration, TENANT_ID);
    verify(ruleMigrationChangeLogDao, never()).save(authorityRestoreMigration, TENANT_ID);
  }

  private void givenAppliedMigrations(UUID... migrationIds) {
    when(ruleMigrationChangeLogDao.getMigrationIds(TENANT_ID))
      .thenReturn(Future.succeededFuture(List.of(migrationIds)));
  }

  private void givenMigrationSucceeds(CustomMigration migration) {
    when(migration.migrate(TENANT_ID)).thenReturn(Future.succeededFuture());
  }

  private void givenSaveSucceeds() {
    when(ruleMigrationChangeLogDao.save(any(), anyString())).thenReturn(Future.succeededFuture());
  }
}
