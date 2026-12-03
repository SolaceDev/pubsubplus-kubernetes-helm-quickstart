package com.solace.poc.springclient;

import java.util.Map;

public final class Verdict {
    /**
     * Maps a scenario ID to the bridge deviation (DEV-nnn) that explains why the bridge's Outcome legitimately
     * differs from RabbitMQ's.
     *
     * <p>It starts empty on purpose. Add an entry only after a real run shows a difference, and only when the
     * bridge's deviation register (the "Every entry in full" section of the bridge docs) has an active entry that
     * describes exactly that difference. Each entry carries a comment quoting the register line that justifies it:
     *
     * <pre>
     *   // DEV-001 "Transient things survive a broker restart" (register, Kind: invisible or safer)
     *   Map.entry("spring.admin-declare", "DEV-001")
     * </pre>
     *
     * <p>Never add an entry to silence a difference the register does not describe: that is a MISMATCH and must
     * stay one.
     */
    public static final Map<String, String> EXPECTED_DEVIATIONS = Map.of();

    private Verdict() {}

    /**
     * Compares the RabbitMQ and bridge outcomes of one scenario. Outcomes are equal when both ok and detail are
     * equal, so two identical failures still match. When they differ, {@code dev} (the scenario's
     * EXPECTED_DEVIATIONS entry, or "") decides between an expected deviation and a MISMATCH.
     */
    public static String of(Outcome rabbit, Outcome bridge, String dev) {
        if (rabbit.equals(bridge)) {
            return "match";
        }
        if (dev != null && !dev.isEmpty()) {
            return "expected deviation " + dev;
        }
        return "MISMATCH";
    }
}
