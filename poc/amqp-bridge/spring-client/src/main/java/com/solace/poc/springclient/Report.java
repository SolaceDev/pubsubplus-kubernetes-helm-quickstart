package com.solace.poc.springclient;

import java.util.ArrayList;
import java.util.List;

public final class Report {
    private Report() {}

    /** One line of the comparison table. */
    public record Row(String id, Outcome rabbit, Outcome bridge, String verdict) {}

    private static String cell(Outcome o) {
        return (o.ok() ? "ok " : "FAIL ") + o.detail();
    }

    /** An aligned "scenario | rabbitmq | bridge | verdict" table. */
    public static String table(List<Row> rows) {
        String[] header = {"scenario", "rabbitmq", "bridge", "verdict"};
        int[] widths = new int[header.length];
        for (int i = 0; i < header.length; i++) {
            widths[i] = header[i].length();
        }
        List<String[]> cells = new ArrayList<>();
        for (Row r : rows) {
            String[] c = {r.id(), cell(r.rabbit()), cell(r.bridge()), r.verdict()};
            for (int j = 0; j < c.length; j++) {
                widths[j] = Math.max(widths[j], c[j].length());
            }
            cells.add(c);
        }
        StringBuilder sb = new StringBuilder();
        line(sb, header, widths);
        String[] seps = new String[widths.length];
        for (int i = 0; i < widths.length; i++) {
            seps[i] = "-".repeat(widths[i]);
        }
        sb.append(String.join("-+-", seps)).append('\n');
        for (String[] c : cells) {
            line(sb, c, widths);
        }
        return sb.toString();
    }

    private static void line(StringBuilder sb, String[] cols, int[] widths) {
        String[] parts = new String[cols.length];
        for (int i = 0; i < cols.length; i++) {
            parts[i] = String.format("%-" + widths[i] + "s", cols[i]);
        }
        sb.append(String.join(" | ", parts).stripTrailing()).append('\n');
    }

    /**
     * 1 if any row is a MISMATCH, or if RabbitMQ failed a scenario: RabbitMQ is the reference and is never expected
     * to fail, so a failure there means the run proves nothing (for example both targets are down and every row
     * "matches"). Otherwise 0.
     */
    public static int exitCode(List<Row> rows) {
        for (Row r : rows) {
            if (r.verdict().equals("MISMATCH") || !r.rabbit().ok()) {
                return 1;
            }
        }
        return 0;
    }

    public static String summary(List<Row> rows) {
        int match = 0, dev = 0, mis = 0, bothFail = 0;
        for (Row r : rows) {
            if (!r.rabbit().ok() && !r.bridge().ok()) {
                bothFail++;
            }
            if (r.verdict().equals("match")) {
                match++;
            } else if (r.verdict().equals("MISMATCH")) {
                mis++;
            } else {
                dev++;
            }
        }
        // A row where both targets failed the same way still matches, but it proves nothing about the bridge;
        // count it so it is not overlooked.
        return String.format("%d scenarios: %d match, %d expected deviation, %d MISMATCH (%d failed on both targets)",
                rows.size(), match, dev, mis, bothFail);
    }
}
