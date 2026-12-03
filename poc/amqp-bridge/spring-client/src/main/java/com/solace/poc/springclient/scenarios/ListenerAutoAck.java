package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

/** A SimpleMessageListenerContainer with AUTO ack receives N messages in order. */
public class ListenerAutoAck extends AbstractScenario {
    private static final int N = 5;

    @Override
    public String id() {
        return "spring.listener-auto-ack";
    }

    @Override
    String check(Ctx c) throws Exception {
        String q = c.queue("q");
        List<String> bodies = new CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(N);
        SimpleMessageListenerContainer lc = c.track(new SimpleMessageListenerContainer(c.cf));
        lc.setQueueNames(q);
        lc.setAcknowledgeMode(AcknowledgeMode.AUTO);
        lc.setMessageListener((Message m) -> {
            bodies.add(new String(m.getBody()));
            done.countDown();
        });
        lc.start();
        RabbitTemplate t = new RabbitTemplate(c.cf);
        // One channel for all publishes: with confirms on, Spring may hand successive sends different channels,
        // and messages published on different channels have no ordering guarantee.
        t.invoke(ops -> {
            for (int i = 0; i < N; i++) {
                ops.convertAndSend("", q, "m" + i);
            }
            return null;
        });
        if (!done.await(WAIT_MS, TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException("received " + bodies.size() + " of " + N);
        }
        return "bodies:" + String.join(",", bodies);
    }
}
