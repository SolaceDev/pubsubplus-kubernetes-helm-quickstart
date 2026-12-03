package com.solace.poc.springclient;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

/**
 * Per-scenario, per-target resources: a connection factory, a RabbitAdmin, and a record of every queue, exchange and
 * listener container created so that {@link #close()} removes them. The scenario's {@code finally} calls close.
 */
public final class Ctx implements AutoCloseable {
    public static final String RUN_ID = Long.toHexString(System.nanoTime() & 0xffffffffL);
    private static final AtomicInteger SEQ = new AtomicInteger();

    public final Target target;
    public final CachingConnectionFactory cf;
    public final RabbitAdmin admin;
    private CachingConnectionFactory plainCf;
    private final Deque<SimpleMessageListenerContainer> containers = new ArrayDeque<>();
    private final Deque<String> queues = new ArrayDeque<>();
    private final Deque<String> exchanges = new ArrayDeque<>();

    public Ctx(Target target) {
        this.target = target;
        this.cf = target.connectionFactory();
        this.admin = new RabbitAdmin(cf);
    }

    /** A second connection factory without confirms or returns, destroyed by {@link #close()}. */
    public CachingConnectionFactory plainConnectionFactory() {
        if (plainCf == null) {
            plainCf = target.connectionFactory(false);
        }
        return plainCf;
    }

    /** A resource name unique to the run, the target and the call. */
    public String name(String base) {
        return "poc-spring-" + base + "-" + target.name() + "-" + RUN_ID + "-" + SEQ.incrementAndGet();
    }

    /** Declares a durable queue (RabbitMQ 4.4 refuses transient non-exclusive ones) and tracks it for cleanup. */
    public String queue(String base, Map<String, Object> args) {
        String n = name(base);
        queues.push(n);
        admin.declareQueue(new Queue(n, true, false, false, args));
        return n;
    }

    public String queue(String base) {
        return queue(base, null);
    }

    public String exchange(Exchange x) {
        exchanges.push(x.getName());
        admin.declareExchange(x);
        return x.getName();
    }

    public SimpleMessageListenerContainer track(SimpleMessageListenerContainer c) {
        c.setShutdownTimeout(2000);
        containers.push(c);
        return c;
    }

    @Override
    public void close() {
        Thread.interrupted(); // a timed-out scenario arrives interrupted; cleanup must still run
        for (SimpleMessageListenerContainer c : containers) {
            try {
                c.stop();
            } catch (RuntimeException e) {
                target.log("cleanup: stop container: " + e.getClass().getSimpleName());
            }
        }
        for (String q : queues) {
            try {
                admin.deleteQueue(q);
            } catch (RuntimeException e) {
                target.log("cleanup: delete queue: " + e.getClass().getSimpleName());
            }
        }
        for (String x : exchanges) {
            try {
                admin.deleteExchange(x);
            } catch (RuntimeException e) {
                target.log("cleanup: delete exchange: " + e.getClass().getSimpleName());
            }
        }
        cf.destroy();
        if (plainCf != null) {
            plainCf.destroy();
        }
    }
}
