package com.solace.poc.springclient;

import com.solace.poc.springclient.scenarios.AdminDeclare;
import com.solace.poc.springclient.scenarios.ConfirmsReturns;
import com.solace.poc.springclient.scenarios.ListenerAutoAck;
import com.solace.poc.springclient.scenarios.ListenerRejectDlx;
import com.solace.poc.springclient.scenarios.ListenerRetry;
import com.solace.poc.springclient.scenarios.Prefetch;
import com.solace.poc.springclient.scenarios.RequestReply;
import com.solace.poc.springclient.scenarios.TemplateJson;
import com.solace.poc.springclient.scenarios.Transacted;
import java.util.List;

public final class Scenarios {
    private Scenarios() {}

    public static List<Scenario> all() {
        return List.of(new AdminDeclare(), new TemplateJson(), new ConfirmsReturns(), new ListenerAutoAck(),
                new ListenerRejectDlx(), new ListenerRetry(), new Prefetch(), new RequestReply(), new Transacted());
    }
}
