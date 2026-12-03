package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

/** The listener throws AmqpRejectAndDontRequeueException; the message lands on the DLQ with x-death count 1. */
public class ListenerRejectDlx extends AbstractScenario {
    @Override
    public String id() {
        return "spring.listener-reject-dlx";
    }

    @Override
    String check(Ctx c) {
        DlxSupport s = new DlxSupport(c);
        SimpleMessageListenerContainer lc = c.track(new SimpleMessageListenerContainer(c.cf));
        lc.setQueueNames(s.work);
        lc.setMessageListener((Message m) -> {
            throw new AmqpRejectAndDontRequeueException("rejected on purpose");
        });
        lc.start();
        new RabbitTemplate(c.cf).convertAndSend("", s.work, "poison");
        return s.describeDead(c);
    }
}
