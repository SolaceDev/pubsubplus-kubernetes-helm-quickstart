package com.solace.poc.springclient;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory.ConfirmType;

/** One broker endpoint. The password is never printed: toString and {@link #scrub} redact it. */
public record Target(String name, String host, int port, String user, String pass) {

    /** A connection factory with correlated confirms and returns on; the caller destroys it. */
    public CachingConnectionFactory connectionFactory() {
        return connectionFactory(true);
    }

    /**
     * With confirmsAndReturns false, a plain factory: AMQP does not allow publisher confirms and transactions on
     * the same channel, so the transacted scenario needs one.
     */
    public CachingConnectionFactory connectionFactory(boolean confirmsAndReturns) {
        CachingConnectionFactory cf = new CachingConnectionFactory(host, port);
        cf.setUsername(user);
        cf.setPassword(pass);
        if (confirmsAndReturns) {
            cf.setPublisherConfirmType(ConfirmType.CORRELATED);
            cf.setPublisherReturns(true);
        }
        cf.setConnectionTimeout(5000);
        cf.getRabbitConnectionFactory().setRequestedHeartbeat(10);
        cf.getRabbitConnectionFactory().setHandshakeTimeout(5000);
        return cf;
    }

    /** Removes the password, raw and URL-escaped, from s. */
    public String scrub(String s) {
        if (pass == null || pass.isEmpty() || s == null) {
            return s;
        }
        String query = URLEncoder.encode(pass, StandardCharsets.UTF_8);
        String path = query.replace("+", "%20");
        for (String p : new String[] {pass, query, path}) {
            s = s.replace(p, "xxxxx");
        }
        return s;
    }

    /** Logs a line to stderr with the target's password scrubbed. */
    public void log(String line) {
        System.err.println("[" + name + "] " + scrub(line));
    }

    @Override
    public String toString() {
        return "Target[" + name + " " + host + ":" + port + " user=" + user + "]";
    }
}
