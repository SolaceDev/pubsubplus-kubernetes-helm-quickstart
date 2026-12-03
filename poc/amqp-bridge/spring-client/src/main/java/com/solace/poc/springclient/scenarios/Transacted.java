package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import org.springframework.amqp.rabbit.transaction.RabbitTransactionManager;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** channelTransacted=true: a rollback publishes nothing and a commit publishes one. */
public class Transacted extends AbstractScenario {
    @Override
    public String id() {
        return "spring.transacted";
    }

    @Override
    String check(Ctx c) {
        String q = c.queue("q");
        CachingConnectionFactory plain = c.plainConnectionFactory();
        RabbitTemplate tx = new RabbitTemplate(plain);
        tx.setChannelTransacted(true);
        TransactionTemplate tt = new TransactionTemplate(new RabbitTransactionManager(plain));
        try {
            tt.executeWithoutResult(s -> {
                tx.convertAndSend("", q, "rolled-back");
                throw new IllegalStateException("rollback on purpose");
            });
        } catch (IllegalStateException expected) {
            // the rollback is the point
        }
        RabbitTemplate rx = new RabbitTemplate(plain);
        rx.setReceiveTimeout(1500);
        Object afterRollback = rx.receiveAndConvert(q);
        tt.executeWithoutResult(s -> tx.convertAndSend("", q, "committed"));
        rx.setReceiveTimeout(WAIT_MS);
        Object afterCommit = rx.receiveAndConvert(q);
        return "rollback:" + (afterRollback == null ? "none" : afterRollback) + " commit:" + afterCommit;
    }
}
