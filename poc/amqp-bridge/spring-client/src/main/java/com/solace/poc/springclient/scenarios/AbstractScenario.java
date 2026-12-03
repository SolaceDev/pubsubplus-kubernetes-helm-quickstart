package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import com.solace.poc.springclient.Errors;
import com.solace.poc.springclient.Outcome;
import com.solace.poc.springclient.Scenario;
import com.solace.poc.springclient.Target;

/**
 * Runs {@link #check} with a fresh {@link Ctx} and always closes it. The returned string is the Outcome detail. An
 * exception means the scenario could not finish: the Outcome is a failure whose detail is the normalised error, and
 * the log line (password scrubbed) names the exception class and message.
 */
abstract class AbstractScenario implements Scenario {
    static final long WAIT_MS = 5000;

    abstract String check(Ctx c) throws Exception;

    @Override
    public final Outcome run(Target t) {
        try (Ctx c = new Ctx(t)) {
            return new Outcome(true, check(c));
        } catch (Throwable e) {
            t.log(id() + ": " + e.getClass().getSimpleName() + ": " + firstLine(e.getMessage()));
            return new Outcome(false, Errors.detail(e));
        }
    }

    private static String firstLine(String s) {
        if (s == null) {
            return "";
        }
        int i = s.indexOf('\n');
        return i < 0 ? s : s.substring(0, i);
    }
}
