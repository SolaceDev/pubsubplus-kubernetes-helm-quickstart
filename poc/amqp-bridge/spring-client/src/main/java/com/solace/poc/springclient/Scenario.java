package com.solace.poc.springclient;

/** One check, run with identical code against each target. */
public interface Scenario {
    String id();

    Outcome run(Target t);
}
