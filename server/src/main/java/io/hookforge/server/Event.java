package io.hookforge.server;

/** A business event. payload is the exact JSON text that will be signed and sent. */
public record Event(String eventId, String eventType, String entityId, long entityVersion, String payload) {}
