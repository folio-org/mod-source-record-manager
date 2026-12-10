package org.folio.verticle;

import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_COMPLETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.springframework.beans.factory.config.BeanDefinition.SCOPE_PROTOTYPE;

import java.util.Arrays;
import java.util.List;
import org.folio.kafka.AsyncRecordHandler;
import org.folio.kafka.ProcessRecordErrorHandler;
import org.folio.rest.impl.InitApiImpl;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

/**
 * Verticle to process DI_COMPLETE, DI_ERROR events.
 * Marked with SCOPE_PROTOTYPE to support deploying more than 1 instance.
 *
 * @see InitApiImpl
 */
@Component
@Scope(SCOPE_PROTOTYPE)
@SuppressWarnings("java:S6813")
public class DataImportConsumersVerticle extends AbstractConsumersVerticle<String, byte[]> {

  @Autowired
  @Qualifier("dataImportKafkaHandler")
  private AsyncRecordHandler<String, byte[]> dataImportKafkaHandler;

  @Autowired
  @Qualifier("dataImportErrorHandler")
  private ProcessRecordErrorHandler<String, byte[]> errorHandler;

  @Override
  public List<String> getEvents() {
    return Arrays.asList(DI_COMPLETED.value(), DI_ERROR.value());
  }

  @Override
  public AsyncRecordHandler<String, byte[]> getHandler() {
    return this.dataImportKafkaHandler;
  }

  @Override
  public ProcessRecordErrorHandler<String, byte[]> getErrorHandler() {
    return this.errorHandler;
  }

  @Override
  public String getDeserializerClass() {
    return "org.apache.kafka.common.serialization.ByteArrayDeserializer";
  }
}
