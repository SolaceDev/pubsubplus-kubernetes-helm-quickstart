package com.solace.poc.springclient;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.ShutdownSignalException;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import org.springframework.amqp.AmqpAuthenticationException;

/** Normalises exceptions to a comparable string: the AMQP reply code plus its class name, "timeout" or "error". */
public final class Errors {
    private static final Map<Integer, String> CLASSES = Map.ofEntries(
            Map.entry(311, "CONTENT_TOO_LARGE"), Map.entry(312, "NO_ROUTE"), Map.entry(313, "NO_CONSUMERS"),
            Map.entry(320, "CONNECTION_FORCED"), Map.entry(402, "INVALID_PATH"), Map.entry(403, "ACCESS_REFUSED"),
            Map.entry(404, "NOT_FOUND"), Map.entry(405, "RESOURCE_LOCKED"), Map.entry(406, "PRECONDITION_FAILED"),
            Map.entry(501, "FRAME_ERROR"), Map.entry(502, "SYNTAX_ERROR"), Map.entry(503, "COMMAND_INVALID"),
            Map.entry(504, "CHANNEL_ERROR"), Map.entry(505, "UNEXPECTED_FRAME"), Map.entry(506, "RESOURCE_ERROR"),
            Map.entry(530, "NOT_ALLOWED"), Map.entry(540, "NOT_IMPLEMENTED"), Map.entry(541, "INTERNAL_ERROR"));

    private Errors() {}

    public static String replyCode(int code) {
        String c = CLASSES.get(code);
        return c == null ? Integer.toString(code) : code + " " + c;
    }

    /** The server's free text is dropped because the bridge may word it differently. */
    public static String detail(Throwable err) {
        for (Throwable t = err; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof AmqpAuthenticationException
                    || t instanceof com.rabbitmq.client.AuthenticationFailureException) {
                return replyCode(403);
            }
            if (t instanceof ShutdownSignalException s) {
                if (s.getReason() instanceof AMQP.Channel.Close c) {
                    return replyCode(c.getReplyCode());
                }
                if (s.getReason() instanceof AMQP.Connection.Close c) {
                    return replyCode(c.getReplyCode());
                }
            }
            if (t instanceof TimeoutException || t instanceof InterruptedException) {
                return "timeout";
            }
        }
        return "error";
    }
}
