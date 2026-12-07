package org.folio.verticle.periodic;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import io.vertx.core.Future;
import org.folio.dao.JobExecutionDao;
import org.folio.services.TenantDataProvider;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class PeriodicDeleteJobExecutionVerticleTest {
  private static final String TENANT_ID = "diku";
  private static final int DIFF_NUMBER_OF_DAYS = 2;

  @Mock
  private TenantDataProvider tenantDataProvider;
  @Mock
  private JobExecutionDao jobExecutionDao;

  @InjectMocks
  private PeriodicDeleteJobExecutionVerticle verticle;

  @BeforeEach
  void setUp() {
    ReflectionTestUtils.setField(verticle, "diffNumberOfDays", DIFF_NUMBER_OF_DAYS);
  }

  @Test
  @DisplayName("should hard delete job executions when tenants are available")
  void shouldDeleteJobExecutions_whenTenantsAreAvailable() {
    // given
    when(tenantDataProvider.getModuleTenants()).thenReturn(Future.succeededFuture(Lists.newArrayList(TENANT_ID)));
    when(jobExecutionDao.hardDeleteJobExecutions(DIFF_NUMBER_OF_DAYS, TENANT_ID))
      .thenReturn(Future.succeededFuture(true));

    // when
    verticle.executePeriodicJob();

    // then
    verify(jobExecutionDao).hardDeleteJobExecutions(DIFF_NUMBER_OF_DAYS, TENANT_ID);
  }

  @Test
  @DisplayName("should not delete job executions when tenants call fails")
  void shouldNotDeleteJobExecutions_whenTenantsCallFails() {
    // given
    when(tenantDataProvider.getModuleTenants())
      .thenReturn(Future.failedFuture(new RuntimeException("Something went wrong")));

    // when
    verticle.executePeriodicJob();

    // then
    verify(jobExecutionDao, never()).hardDeleteJobExecutions(eq(DIFF_NUMBER_OF_DAYS), anyString());
  }
}
