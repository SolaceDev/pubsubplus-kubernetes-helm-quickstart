package com.solace.poc.springclient;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Runs each scenario against RabbitMQ, then the bridge, with a bounded timeout, and judges it. */
public final class Runner {
    public static final long TIMEOUT_SECONDS = 15;

    private Runner() {}

    public static List<Report.Row> compare(List<Scenario> scenarios, Target rabbit, Target bridge, long timeoutSeconds) {
        ExecutorService pool = Executors.newCachedThreadPool(r -> {
            Thread th = new Thread(r, "scenario");
            th.setDaemon(true); // a hung scenario must not keep the JVM alive
            return th;
        });
        try {
            List<Report.Row> rows = new ArrayList<>();
            for (Scenario sc : scenarios) {
                Outcome r = runOne(pool, sc, rabbit, timeoutSeconds);
                Outcome b = runOne(pool, sc, bridge, timeoutSeconds);
                rows.add(new Report.Row(sc.id(), r, b, Verdict.of(r, b, Verdict.EXPECTED_DEVIATIONS.get(sc.id()))));
            }
            return rows;
        } finally {
            pool.shutdownNow();
        }
    }

    static Outcome runOne(ExecutorService pool, Scenario sc, Target t, long timeoutSeconds) {
        Future<Outcome> f = pool.submit(() -> sc.run(t));
        try {
            return f.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            f.cancel(true); // interrupts the scenario so its finally block cleans up
            t.log(sc.id() + ": timed out after " + timeoutSeconds + "s");
            return new Outcome(false, "timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Outcome(false, "timeout");
        } catch (ExecutionException e) {
            t.log(sc.id() + ": " + e.getCause().getClass().getSimpleName());
            return new Outcome(false, "error");
        }
    }
}
