package org.folio.services.progress;

import static java.lang.String.format;
import static org.folio.services.progress.JobExecutionProgressUtil.getBatchJobProgressProducer;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.MessageProducer;
import java.util.function.UnaryOperator;
import javax.ws.rs.NotFoundException;
import org.folio.dao.JobExecutionDao;
import org.folio.dao.JobExecutionProgressDao;
import org.folio.dao.util.PostgresClientFactory;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.rest.jaxrs.model.JobExecutionProgress;
import org.folio.rest.jaxrs.model.Progress;
import org.springframework.stereotype.Service;

@Service
public class JobExecutionProgressServiceImpl implements JobExecutionProgressService {

  private final JobExecutionProgressDao jobExecutionProgressDao;
  private final PostgresClientFactory pgClientFactory;
  private final JobExecutionDao jobExecutionDao;

  private final MessageProducer<BatchableJobExecutionProgress> jobExecutionProgressMessageProducer;

  public JobExecutionProgressServiceImpl(JobExecutionProgressDao jobExecutionProgressDao,
                                         PostgresClientFactory pgClientFactory, JobExecutionDao jobExecutionDao,
                                         Vertx vertx) {
    this.jobExecutionProgressDao = jobExecutionProgressDao;
    this.pgClientFactory = pgClientFactory;
    this.jobExecutionDao = jobExecutionDao;
    this.jobExecutionProgressMessageProducer = getBatchJobProgressProducer(vertx);
  }

  @Override
  public Future<JobExecutionProgress> getByJobExecutionId(String jobExecutionId, String tenantId) {
    return jobExecutionProgressDao.getByJobExecutionId(jobExecutionId, tenantId)
      .map(progress -> progress.orElseThrow(() ->
        new NotFoundException(
          format("JobExecutionProgress for job with job_execution_id %s was not found", jobExecutionId))));
  }

  @Override
  public Future<JobExecutionProgress> initializeJobExecutionProgress(String jobExecutionId, Integer totalRecords,
                                                                     String tenantId) {
    Progress jobProgress = new Progress().withJobExecutionId(jobExecutionId)
      .withCurrent(0)
      .withTotal(totalRecords);

    return pgClientFactory.createInstance(tenantId).withTrans(connection ->
      jobExecutionProgressDao.initializeJobExecutionProgress(connection, jobExecutionId, totalRecords, tenantId)
        .compose(
          progress -> jobExecutionDao.updateJobExecutionProgress(connection, jobProgress, tenantId).map(progress))
    );
  }

  @Override
  public Future<JobExecutionProgress> updateJobExecutionProgress(String jobExecutionId,
                                                                 UnaryOperator<JobExecutionProgress> progressMutator,
                                                                 String tenantId) {
    return jobExecutionProgressDao.updateByJobExecutionId(jobExecutionId, progressMutator, tenantId);
  }

  @Override
  public Future<Void> updateCompletionCounts(String jobExecutionId, int successCountDelta, int errorCountDelta,
                                             ConnectionParams params) {
    JobExecutionProgress jobExecutionProgress = new JobExecutionProgress().withJobExecutionId(jobExecutionId)
      .withCurrentlySucceeded(successCountDelta)
      .withCurrentlyFailed(errorCountDelta);
    BatchableJobExecutionProgress batchableJobExecutionProgress =
      new BatchableJobExecutionProgress(params, jobExecutionProgress);
    return jobExecutionProgressMessageProducer.write(batchableJobExecutionProgress);
  }
}
