package org.folio.verticle.consumers.util;

public record QmCompletedEventPayload(String recordId, String errorMessage) {

}
