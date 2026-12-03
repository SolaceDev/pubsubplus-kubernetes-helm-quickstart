package com.solace.poc.springclient;

/**
 * The comparable result of one scenario against one target.
 *
 * <p>{@code ok} is false only when the scenario could not finish (a setup step failed, a timeout). An AMQP error a
 * scenario provokes on purpose is an observation, reported with {@code ok} true and the error in {@code detail}.
 *
 * <p>{@code detail} holds only what RabbitMQ semantics fix: message bodies in order, normalised reply codes
 * ("312 NO_ROUTE"), counts and flags. It never holds server-generated names, timestamps, versions or delivery tags.
 */
public record Outcome(boolean ok, String detail) {}
