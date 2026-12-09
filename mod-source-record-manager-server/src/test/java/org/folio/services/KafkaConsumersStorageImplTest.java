package org.folio.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_RAW_RECORDS_CHUNK_READ;

import org.folio.kafka.KafkaConsumerWrapper;
import org.folio.verticle.consumers.consumerstorage.KafkaConsumersStorage;
import org.folio.verticle.consumers.consumerstorage.KafkaConsumersStorageImpl;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class KafkaConsumersStorageImplTest {

  private final KafkaConsumersStorage kafkaConsumersStorage = new KafkaConsumersStorageImpl();

  @DisplayName("should store consumer when it is added")
  @Test
  void shouldStoreConsumer_whenAdded() {
    // when
    addRawRecordsConsumer();

    // then
    assertThat(kafkaConsumersStorage.getConsumersList()).hasSize(1);
  }

  @DisplayName("should return consumer when requested by event name")
  @Test
  void shouldReturnConsumer_whenRequestedByEventName() {
    // given
    addRawRecordsConsumer();

    // when
    var consumers = kafkaConsumersStorage.getConsumersByEvent(DI_RAW_RECORDS_CHUNK_READ.value());

    // then
    assertThat(consumers).isNotNull();
  }

  private void addRawRecordsConsumer() {
    kafkaConsumersStorage.addConsumer(DI_RAW_RECORDS_CHUNK_READ.value(),
      KafkaConsumerWrapper.<String, String>builder().build());
  }
}
