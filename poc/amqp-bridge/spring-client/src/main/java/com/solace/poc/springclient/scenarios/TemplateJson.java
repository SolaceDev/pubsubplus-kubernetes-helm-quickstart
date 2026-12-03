package com.solace.poc.springclient.scenarios;

import com.solace.poc.springclient.Ctx;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.DefaultJackson2JavaTypeMapper;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;

/** RabbitTemplate with Jackson2JsonMessageConverter: a POJO round-trips equal, with content_type application/json. */
public class TemplateJson extends AbstractScenario {
    public record Order(String id, int qty) {}

    @Override
    public String id() {
        return "spring.template-json";
    }

    @Override
    String check(Ctx c) {
        String q = c.queue("q");
        Jackson2JsonMessageConverter conv = new Jackson2JsonMessageConverter();
        DefaultJackson2JavaTypeMapper mapper = new DefaultJackson2JavaTypeMapper();
        mapper.setTrustedPackages(Order.class.getPackageName(), TemplateJson.class.getPackageName());
        conv.setJavaTypeMapper(mapper);
        RabbitTemplate t = new RabbitTemplate(c.cf);
        t.setMessageConverter(conv);
        t.setReceiveTimeout(WAIT_MS);
        Order sent = new Order("o-1", 3);
        t.convertAndSend("", q, sent);
        t.convertAndSend("", q, sent);
        Message raw = t.receive(q);
        String contentType = raw == null ? "none" : raw.getMessageProperties().getContentType();
        Object back = t.receiveAndConvert(q);
        return "equal:" + sent.equals(back) + " content_type:" + contentType;
    }
}
