package org.folio.services.flowcontrol;

import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_RAW_RECORDS_CHUNK_READ;

import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.PostConstruct;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.tuple.Pair;
import org.folio.kafka.KafkaConsumerWrapper;
import org.folio.verticle.consumers.consumerstorage.KafkaConsumersStorage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Log4j2
@Service
@EnableScheduling
public class RawRecordsFlowControlServiceImpl implements RawRecordsFlowControlService {

  private static final Integer INSTANCE_ID = new Random().nextInt(9);
  private final KafkaConsumersStorage consumersStorage;
  /**
   * Represents the current state of flow control to make decisions when need to make new fetch call.
   * It is basically counter, that increasing when DI_RAW_RECORDS_CHUNK_READ event comes and decreasing when
   * DI_COMPLETE, DI_ERROR, duplicated chunks come.
   *
   * <p>
   * When current state below di.flow.control.records.threshold -
   * all raw records consumers from consumer's group should fetch.
   */
  private final Map<String, Integer> currentState = new ConcurrentHashMap<>();

  /**
   * Represents the previous flow control state to decide when to turn on the consumer to get the next chunk of data,
   * in case a module instance has not received any messages in 2 minutes (for example, when the second module
   * instance processed them).
   */
  private final Map<String, Pair<Integer, Integer>> historyState = new ConcurrentHashMap<>();
  @Value("${di.flow.control.max.simultaneous.chunks:2}")
  private Integer maxSimultaneousChunks;
  @Value("${di.flow.control.records.threshold:25}")
  private Integer recordsThreshold;
  @Value("${di.flow.control.enable:true}")
  private boolean enableFlowControl;

  public RawRecordsFlowControlServiceImpl(KafkaConsumersStorage consumersStorage) {
    this.consumersStorage = consumersStorage;
  }

  @PostConstruct
  public void init() {
    log.info("init:: Flow control feature is {}, instanceId: {}", enableFlowControl
                                                                  ? "enabled"
                                                                  : "disabled", INSTANCE_ID);
  }

  /**
   * This method schedules resetting state of flow control. By default, it triggered each 1 mins.
   * This is distributed system and count of raw records pushed to process can be not corresponding
   * with DI_COMPLETE/DI_ERROR, for example because of imports are stuck.
   *
   * <p>
   * For example, batch size - 50 records, max simultaneous - 1 batch, records threshold - 25.
   * Flow control receives 50 records (1 batch) and pause consumers, 20 DI_COMPLETE events came,
   * 30 was missed due to some DB issue.
   * Current state would equals to 30 and threshold will never met 25 records so consumers will be paused forever
   * and as a result all subsequent imports will not have a chance to execute.
   *
   * <p>
   * This scheduled method to reset state intended to prevent that. The correlation between max simultaneous and records
   * threshold can be missed during resetting that can cause that resume/pause cycle may not be as usual, because we are
   * starting from clear state after reset, but any events would not be missed and consumers never pause forever.
   */
  @Scheduled(initialDelayString = "PT1M", fixedRateString = "${di.flow.control.reset.state.interval:PT1M}")
  public void resetState() {
    if (!enableFlowControl) {
      return;
    }

    currentState.forEach((tenantId, counterVal) -> {
      log.info("resetState:: Tenant: [{}], instanceId:{} ", tenantId, INSTANCE_ID);
      resumeIfThresholdAllows(tenantId);
    });
  }

  @Override
  public void trackChunkReceivedEvent(String tenantId, Integer recordsCount) {
    if (!enableFlowControl) {
      return;
    }

    initFetchMode(tenantId);
    increaseCounterInDb(tenantId, recordsCount);
    log.debug("trackChunkReceivedEvent:: Tenant: [{}], instanceId:{}. Chunk received. Record count: {}, "
              + "Current state: {} ", tenantId, INSTANCE_ID, recordsCount, currentState.get(tenantId));
  }

  @Override
  public void trackChunkDuplicateEvent(String tenantId, Integer recordsCount) {
    if (!enableFlowControl) {
      return;
    }

    decreaseState(tenantId, recordsCount);
    log.debug("trackChunkDuplicateEvent:: Tenant: [{}], instanceId:{}. Record count: {}, Current state:{}",
      tenantId, INSTANCE_ID, recordsCount, currentState.get(tenantId));
  }

  @Override
  public void trackRecordCompleteEvent(String tenantId, Integer recordsCount) {
    if (!enableFlowControl) {
      return;
    }

    decreaseState(tenantId, recordsCount);
    log.debug("trackRecordCompleteEvent:: Tenant: [{}], instanceId:{}. Record count: {}, Current state:{}",
      tenantId, INSTANCE_ID, recordsCount, currentState.get(tenantId));
  }

  @Override
  public void triggerNextChunksFetch(String tenantId) {
    if (!enableFlowControl) {
      return;
    }

    consumersStorage.getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value())
      .forEach(consumer -> {
        log.info("triggerNextChunksFetch:: Before chunks fetch, tenantId: {}, instanceId: {}, Demand: {}, "
                 + "Current state: {}", tenantId, INSTANCE_ID, consumer.demand(), currentState.get(tenantId));
        if (consumer.demand() == 0) {
          consumer.fetch(maxSimultaneousChunks);
        }
        log.info("triggerNextChunksFetch:: After chunks fetch, tenantId: {}, instanceId: {}, Demand: {}, "
                 + "Current state: {}", tenantId, INSTANCE_ID, consumer.demand(), currentState.get(tenantId));
      });
  }

  public void increaseCounterInDb(String tenantId, Integer recordsCount) {
    currentState.compute(tenantId, (k, v) -> v == null ? recordsCount : v + recordsCount);
  }

  public void decreaseCounterInDb(String tenantId, Integer recordsCount) {
    currentState.compute(tenantId, (k, v) -> v == null || v < 0 ? 0 : v - recordsCount);
  }

  private void decreaseState(String tenantId, Integer recordsCount) {
    initFetchMode(tenantId);
    decreaseCounterInDb(tenantId, recordsCount);
    resumeIfThresholdAllows(tenantId);
  }

  private void resumeIfThresholdAllows(String tenantId) {

    log.info("resumeIfThresholdAllows :: Tenant: [{}], instanceId:{}. Before: Current state:{}, History state: {}",
      tenantId, INSTANCE_ID, currentState.get(tenantId), historyState.get(tenantId));
    updatePreviousStateValue(tenantId);

    log.info("resumeIfThresholdAllows :: Tenant: [{}], instanceId:{}. After: Current state:{}, History state: {}",
      tenantId, INSTANCE_ID, currentState.get(tenantId), historyState.get(tenantId));

    consumersStorage.getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value())
      .forEach(consumer -> {
        log.info("resumeIfThresholdAllows :: Tenant: [{}], instanceId:{}. DI_RAW_RECORDS_CHUNK_READ. "
                 + "ConsumerId:{}, Demand:{}, Current state:{}, History state: {}",
          tenantId, INSTANCE_ID, consumer.getId(), consumer.demand(), currentState.get(tenantId),
          historyState.get(tenantId));
        if (consumer.demand() == 0
            && currentState.get(tenantId) <= recordsThreshold
            || isFetchEligible(tenantId)) {
          fetchAndResetCounters(consumer, tenantId);
        }
      });
  }

  private void fetchAndResetCounters(KafkaConsumerWrapper<?, ?> consumer, String tenantId) {
    if (consumer.demand() > maxSimultaneousChunks) {
      consumer.pause(); //set demand to 0, because fetch can only add new demand value when demand > 0
    }
    consumer.fetch(maxSimultaneousChunks);

    log.info("resumeIfThresholdAllows :: Tenant: [{}], instanceId:{}. Fetch: DI_RAW_RECORDS_CHUNK_READ. "
             + "ConsumerId:{}, Demand:{}, Current state:{}, History state:{}", tenantId, INSTANCE_ID,
      consumer.getId(), consumer.demand(),
      currentState.get(tenantId), historyState.get(tenantId));

    //counters reset
    historyState.put(tenantId, Pair.of(0, 0));
    currentState.put(tenantId, 0);
  }

  private boolean isFetchEligible(String tenantId) {
    return isMoreThenZero(historyState.get(tenantId)) > 0;
  }

  private int isMoreThenZero(Pair<Integer, Integer> pair) {
    return pair.getKey() > 0 && pair.getValue() > 0 ? 1 : 0;
  }

  private void updatePreviousStateValue(String tenantId) {
    historyState.putIfAbsent(tenantId, Pair.of(0, 0));
    historyState.computeIfPresent(tenantId, (k, v) ->
      v.getKey().equals(currentState.get(tenantId)) ? Pair.of(v.getKey(), v.getValue() + 1) :
      Pair.of(currentState.get(tenantId), 0));
  }

  private void initFetchMode(String tenantId) {

    // A read stream is either in "flowing" or "fetch" mode
    // initially the stream is in "flowing" mode
    // when the stream is in "flowing" mode, elements are delivered to the handler
    // when the stream is in "fetch" mode, only the number of requested elements will be delivered to the handler
    if (currentState.containsKey(tenantId) && currentState.get(tenantId) == 0) {
      consumersStorage.getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value())
        .forEach(consumer -> {
          consumer.pause();
          consumer.fetch(maxSimultaneousChunks);
        });
    }
  }
}
