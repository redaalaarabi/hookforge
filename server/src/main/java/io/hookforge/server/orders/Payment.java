package io.hookforge.server.orders;

/** A payment as the provider reports it. version rises with every change; updatedMs is provider time. */
public record Payment(String id, long amountCents, String status, long version, long updatedMs) {}
