package com.solace.poc.springclient;

import java.util.Map;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Targets from the environment (RABBIT_HOST/PORT, BRIDGE_HOST/PORT) or --rabbit-url=host:port and
 * --bridge-url=host:port, which override them. Credentials come only from RABBIT_USER, RABBIT_PASS, BRIDGE_USER and
 * BRIDGE_PASS. Messages name the variable or flag but never echo a value.
 */
public record Config(Target rabbit, Target bridge, Pattern only) {

    public static class ConfigException extends RuntimeException {
        public ConfigException(String message) {
            super(message);
        }
    }

    public static Config parse(Map<String, String> env, String[] args) {
        String rabbitUrl = null;
        String bridgeUrl = null;
        Pattern only = null;
        for (String a : args) {
            if (a.startsWith("--rabbit-url=")) {
                rabbitUrl = a.substring("--rabbit-url=".length());
            } else if (a.startsWith("--bridge-url=")) {
                bridgeUrl = a.substring("--bridge-url=".length());
            } else if (a.startsWith("--only=")) {
                try {
                    only = Pattern.compile(a.substring("--only=".length()));
                } catch (PatternSyntaxException e) {
                    throw new ConfigException("--only: not a valid regex");
                }
            } else {
                throw new ConfigException("unknown argument " + a.split("=", 2)[0]);
            }
        }
        Target rabbit = target("rabbitmq", "RABBIT", rabbitUrl, "--rabbit-url", env);
        Target bridge = target("bridge", "BRIDGE", bridgeUrl, "--bridge-url", env);
        return new Config(rabbit, bridge, only);
    }

    private static Target target(String name, String prefix, String arg, String flag, Map<String, String> env) {
        String user = require(env, prefix + "_USER");
        String pass = require(env, prefix + "_PASS");
        String host;
        int port;
        if (arg != null) {
            String[] hp = hostPort(arg, flag);
            host = hp[0];
            port = port(hp[1], flag);
        } else {
            host = require(env, prefix + "_HOST");
            port = port(require(env, prefix + "_PORT"), prefix + "_PORT");
        }
        return new Target(name, host, port, user, pass);
    }

    private static String require(Map<String, String> env, String key) {
        String v = env.get(key);
        if (v == null || v.isEmpty()) {
            throw new ConfigException("missing environment variable " + key);
        }
        return v;
    }

    private static String[] hostPort(String v, String flag) {
        if (v.contains("://") || v.contains("@")) {
            throw new ConfigException(flag + ": want host:port, without a scheme or credentials (they come from the environment)");
        }
        int i = v.lastIndexOf(':');
        if (i <= 0 || i == v.length() - 1) {
            throw new ConfigException(flag + ": want host:port");
        }
        return new String[] {v.substring(0, i), v.substring(i + 1)};
    }

    private static int port(String v, String what) {
        try {
            int p = Integer.parseInt(v);
            if (p >= 1 && p <= 65535) {
                return p;
            }
        } catch (NumberFormatException ignored) {
            // falls through to the error below
        }
        throw new ConfigException(what + ": port must be 1-65535");
    }
}
