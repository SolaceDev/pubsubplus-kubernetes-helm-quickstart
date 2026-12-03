package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.adapter.MessageListenerAdapter;

/** convertSendAndReceive with direct reply-to, answered by a POJO responder as @RabbitListener would be. */
public class RequestReply extends AbstractScenario {
    public static class Responder {
        public String handleMessage(String in) {
            return "echo:" + in;
        }
    }

    @Override
    public String id() {
        return "spring.request-reply";
    }

    @Override
    String check(Ctx c) {
        String q = c.queue("rpc");
        SimpleMessageListenerContainer lc = c.track(new SimpleMessageListenerContainer(c.cf));
        lc.setQueueNames(q);
        lc.setMessageListener(new MessageListenerAdapter(new Responder()));
        lc.start();
        RabbitTemplate t = new RabbitTemplate(c.cf);
        t.setReplyTimeout(WAIT_MS);
        Object reply = t.convertSendAndReceive("", q, "ping");
        if (reply == null) {
            throw new IllegalStateException("no reply", new java.util.concurrent.TimeoutException());
        }
        return "reply:" + reply;
    }
}
