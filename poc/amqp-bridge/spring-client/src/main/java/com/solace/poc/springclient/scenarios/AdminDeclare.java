package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import java.util.Properties;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

/** RabbitAdmin declares a topic exchange, a durable queue and a binding; the binding routes; getQueueProperties. */
public class AdminDeclare extends AbstractScenario {
    @Override
    public String id() {
        return "spring.admin-declare";
    }

    @Override
    String check(Ctx c) {
        String x = c.exchange(new TopicExchange(c.name("x"), true, false));
        String q = c.queue("q");
        c.admin.declareBinding(new Binding(q, Binding.DestinationType.QUEUE, x, "a.#", null));
        Properties p = c.admin.getQueueProperties(q);
        if (p == null) {
            throw new IllegalStateException("getQueueProperties returned null");
        }
        String props = "messages=" + p.get("QUEUE_MESSAGE_COUNT") + ",consumers=" + p.get("QUEUE_CONSUMER_COUNT");
        RabbitTemplate t = new RabbitTemplate(c.cf);
        t.setReceiveTimeout(WAIT_MS);
        t.convertAndSend(x, "a.b.c", "hello");
        Object routed = t.receiveAndConvert(q);
        return "props:" + props + " routed:" + routed;
    }
}
