package org.folio.verticle.consumers.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.DataImportEventTypes.DI_COMPLETED;
import static org.folio.DataImportEventTypes.DI_ERROR;
import static org.folio.DataImportEventTypes.DI_INVOICE_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_INSTANCE_CREATED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_INVENTORY_INSTANCE_UPDATED;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.util.List;
import java.util.stream.Stream;
import org.folio.DataImportEventPayload;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class EventTypeHandlerSelectorTest {

  private final EventTypeHandlerSelector eventTypeHandlerSelector =
    new EventTypeHandlerSelector(new MarcImportEventsHandler(null, null));

  @ParameterizedTest(name = "{0} with chain {1} -> {2}")
  @MethodSource("events")
  @DisplayName("should return handler matching the event type and events chain")
  void shouldReturnMatchingHandler_whenEventTypeAndChainAreGiven(String eventType, List<String> eventsChain,
                                                                 Class<?> expectedHandler) {
    // given
    DataImportEventPayload eventPayload = new DataImportEventPayload()
      .withEventType(eventType)
      .withEventsChain(eventsChain);

    // when
    var handler = eventTypeHandlerSelector.getHandler(eventPayload);

    // then
    assertThat(handler).isInstanceOf(expectedHandler);
  }

  private static Stream<Arguments> events() {
    return Stream.of(
      arguments(DI_INVENTORY_INSTANCE_CREATED.value(), List.of(), MarcImportEventsHandler.class),
      arguments(DI_ERROR.value(), List.of(DI_INVENTORY_INSTANCE_CREATED.value()), MarcImportEventsHandler.class),
      arguments(DI_COMPLETED.value(), List.of(DI_INVENTORY_INSTANCE_UPDATED.value()), MarcImportEventsHandler.class),
      arguments(DI_INVOICE_CREATED.value(), List.of(), InvoiceImportEventHandler.class),
      arguments(DI_ERROR.value(), List.of(DI_INVOICE_CREATED.value()), InvoiceImportEventHandler.class),
      arguments(DI_COMPLETED.value(), List.of(DI_INVOICE_CREATED.value()), InvoiceImportEventHandler.class));
  }
}
