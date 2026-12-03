package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

/** Prefetch 1 and two consumers: slow handlers spread the messages across both, and none are lost. */
public class Prefetch extends AbstractScenario {
    private static final int N = 8;

    @Override
    public String id() {
        return "spring.prefetch";
    }

    @Override
    String check(Ctx c) throws Exception {
        String q = c.queue("q");
        Set<String> threads = ConcurrentHashMap.newKeySet();
        List<String> bodies = new CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(N);
        SimpleMessageListenerContainer lc = c.track(new SimpleMessageListenerContainer(c.cf));
        lc.setQueueNames(q);
        lc.setPrefetchCount(1);
        lc.setConcurrentConsumers(2);
        lc.setMessageListener((Message m) -> {
            threads.add(Thread.currentThread().getName());
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            bodies.add(new String(m.getBody()));
            done.countDown();
        });
        lc.start();
        RabbitTemplate t = new RabbitTemplate(c.cf);
        for (int i = 0; i < N; i++) {
            t.convertAndSend("", q, "m" + i);
        }
        boolean all = done.await(WAIT_MS * 2, TimeUnit.MILLISECONDS);
        if (!all) {
            throw new IllegalStateException("received " + bodies.size() + " of " + N);
        }
        return "total:" + bodies.size() + " distinct:" + bodies.stream().distinct().count()
                + " consumers-used:" + threads.size();
    }
}
