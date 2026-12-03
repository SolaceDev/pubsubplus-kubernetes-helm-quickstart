package com.solace.poc.springclient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class ReportTest {
    private static final Outcome UP = new Outcome(true, "x");

    @Test
    void exitCodeNonZeroOnMismatch() {
        List<Report.Row> ok = List.of(
                new Report.Row("a", UP, UP, "match"),
                new Report.Row("b", UP, UP, "expected deviation DEV-001"));
        assertEquals(0, Report.exitCode(ok));
        List<Report.Row> bad = List.of(ok.get(0), new Report.Row("c", UP, UP, "MISMATCH"));
        assertEquals(1, Report.exitCode(bad));
    }

    @Test
    void exitCodeNonZeroWhenRabbitFails() {
        Outcome down = new Outcome(false, "connect: error");
        assertEquals(1, Report.exitCode(List.of(new Report.Row("a", down, down, "match"))));
    }

    @Test
    void tableColumns() {
        String out = Report.table(List.of(new Report.Row("spring.x",
                new Outcome(true, "acks:3"), new Outcome(false, "timeout"), "MISMATCH")));
        String[] lines = out.stripTrailing().split("\n");
        assertTrue(lines.length >= 3, out);
        assertEquals("scenario | rabbitmq | bridge | verdict", String.join(" ", lines[0].trim().split("\\s+")));
        for (String want : new String[] {"spring.x", "ok acks:3", "FAIL timeout", "MISMATCH"}) {
            assertTrue(lines[2].contains(want), lines[2] + " missing " + want);
        }
    }

    @Test
    void summaryCountsBothFailed() {
        Outcome fail = new Outcome(false, "setup: 541 INTERNAL_ERROR");
        Outcome ok = new Outcome(true, "");
        List<Report.Row> rows = List.of(
                new Report.Row("a", fail, fail, "match"),
                new Report.Row("b", ok, ok, "match"),
                new Report.Row("c", ok, fail, "MISMATCH"));
        assertEquals("3 scenarios: 2 match, 0 expected deviation, 1 MISMATCH (1 failed on both targets)",
                Report.summary(rows));
    }
}
