package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import java.util.concurrent.atomic.AtomicInteger;
import org.aopalliance.aop.Advice;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;

/** A stateless retry interceptor, 3 attempts then a reject: exactly 3 invocations, then the message is on the DLQ. */
public class ListenerRetry extends AbstractScenario {
    @Override
    public String id() {
        return "spring.listener-retry";
    }

    @Override
    String check(Ctx c) {
        DlxSupport s = new DlxSupport(c);
        AtomicInteger calls = new AtomicInteger();
        Advice retry = RetryInterceptorBuilder.stateless()
                .maxAttempts(3)
                .backOffOptions(50, 2.0, 100)
                .recoverer(new RejectAndDontRequeueRecoverer())
                .build();
        SimpleMessageListenerContainer lc = c.track(new SimpleMessageListenerContainer(c.cf));
        lc.setQueueNames(s.work);
        lc.setAdviceChain(retry);
        lc.setMessageListener((Message m) -> {
            calls.incrementAndGet();
            throw new IllegalStateException("fail on purpose");
        });
        lc.start();
        new RabbitTemplate(c.cf).convertAndSend("", s.work, "poison");
        String dead = s.describeDead(c);
        return "invocations:" + calls.get() + " " + dead;
    }
}
