package com.solace.poc.springclient;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class VerdictTest {
    @Test
    void match() {
        Outcome o = new Outcome(true, "bodies:a,b,c");
        assertEquals("match", Verdict.of(o, o, ""));
    }

    @Test
    void expectedDeviation() {
        Outcome r = new Outcome(true, "bodies:a,b");
        Outcome b = new Outcome(true, "bodies:b,a");
        assertEquals("expected deviation DEV-001", Verdict.of(r, b, "DEV-001"));
    }

    @Test
    void mismatch() {
        assertEquals("MISMATCH", Verdict.of(new Outcome(true, "returned:312"), new Outcome(true, "returned:none"), ""));
    }

    @Test
    void okDiffersIsMismatch() {
        assertEquals("MISMATCH", Verdict.of(new Outcome(true, "x"), new Outcome(false, "x"), ""));
    }

    @Test
    void bothFailSameDetailMatches() {
        Outcome o = new Outcome(false, "406 PRECONDITION_FAILED");
        assertEquals("match", Verdict.of(o, o, ""));
    }

    @Test
    void expectedDeviationsStartsEmpty() {
        assertEquals(0, Verdict.EXPECTED_DEVIATIONS.size());
    }
}
