package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import java.util.List;
import java.util.Map;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

/** A work queue that dead-letters to a DLX and DLQ, shared by the two DLX scenarios. */
final class DlxSupport {
    final String work;
    final String dlq;

    DlxSupport(Ctx c) {
        String dlx = c.exchange(new DirectExchange(c.name("dlx"), true, false));
        dlq = c.queue("dlq");
        c.admin.declareBinding(new Binding(dlq, Binding.DestinationType.QUEUE, dlx, "dead", null));
        work = c.queue("work", Map.of("x-dead-letter-exchange", dlx, "x-dead-letter-routing-key", "dead"));
    }

    /** Waits for one dead-lettered message and describes it: its body, x-death count and reason. */
    String describeDead(Ctx c) {
        RabbitTemplate t = new RabbitTemplate(c.cf);
        t.setReceiveTimeout(AbstractScenario.WAIT_MS);
        Message m = t.receive(dlq);
        if (m == null) {
            throw new IllegalStateException("nothing on the dead-letter queue");
        }
        Object xd = m.getMessageProperties().getHeaders().get("x-death");
        String count = "none";
        String reason = "none";
        if (xd instanceof List<?> l && !l.isEmpty() && l.get(0) instanceof Map<?, ?> d) {
            count = String.valueOf(d.get("count"));
            reason = String.valueOf(d.get("reason"));
        }
        return "dlq:" + new String(m.getBody()) + " x-death-count:" + count + " reason:" + reason;
    }
}
