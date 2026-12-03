package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import com.solace.poc.springclient.Errors;
import java.util.concurrent.TimeUnit;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

/** A correlated confirm (ack) for a routable message, and a return (312 NO_ROUTE) for an unroutable mandatory one. */
public class ConfirmsReturns extends AbstractScenario {
    @Override
    public String id() {
        return "spring.confirms-returns";
    }

    @Override
    String check(Ctx c) throws Exception {
        String x = c.exchange(new DirectExchange(c.name("x"), true, false));
        String q = c.queue("q");
        c.admin.declareBinding(new Binding(q, Binding.DestinationType.QUEUE, x, "k", null));
        RabbitTemplate t = new RabbitTemplate(c.cf);
        t.setMandatory(true);
        t.setReturnsCallback(r -> { });

        CorrelationData routable = new CorrelationData();
        t.convertAndSend(x, "k", "routable", routable);
        boolean ack1 = routable.getFuture().get(WAIT_MS, TimeUnit.MILLISECONDS).isAck();

        CorrelationData unroutable = new CorrelationData();
        t.convertAndSend(x, "nope", "unroutable", unroutable);
        boolean ack2 = unroutable.getFuture().get(WAIT_MS, TimeUnit.MILLISECONDS).isAck();
        var returned = unroutable.getReturned();
        String ret = returned == null ? "none" : Errors.replyCode(returned.getReplyCode());
        boolean routableReturned = routable.getReturned() != null;
        return "ack:" + ack1 + " routable-returned:" + routableReturned + " unroutable-ack:" + ack2 + " returned:" + ret;
    }
}
