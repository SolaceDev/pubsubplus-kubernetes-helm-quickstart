package com.solace.poc.springclient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConfigTest {
    private static Map<String, String> env() {
        Map<String, String> e = new HashMap<>();
        e.put("RABBIT_HOST", "rh");
        e.put("RABBIT_PORT", "5672");
        e.put("BRIDGE_HOST", "bh");
        e.put("BRIDGE_PORT", "5673");
        e.put("RABBIT_USER", "ru");
        e.put("RABBIT_PASS", "rp");
        e.put("BRIDGE_USER", "bu");
        e.put("BRIDGE_PASS", "bp");
        return e;
    }

    @Test
    void fromEnv() {
        Config c = Config.parse(env(), new String[] {});
        assertEquals("rh", c.rabbit().host());
        assertEquals(5673, c.bridge().port());
        assertEquals("bu", c.bridge().user());
    }

    @Test
    void argsOverrideEnvHostPort() {
        Config c = Config.parse(env(), new String[] {"--rabbit-url=x:1", "--bridge-url=y:2"});
        assertEquals("x", c.rabbit().host());
        assertEquals(2, c.bridge().port());
    }

    @Test
    void rejectsSchemeAndCredentialsInArgs() {
        assertThrows(Config.ConfigException.class, () -> Config.parse(env(), new String[] {"--rabbit-url=amqp://u:p@h:5672"}));
        assertThrows(Config.ConfigException.class, () -> Config.parse(env(), new String[] {"--bridge-url=u:p@h:5672"}));
        assertThrows(Config.ConfigException.class, () -> Config.parse(env(), new String[] {"--bridge-url=hostonly"}));
    }

    @Test
    void messageNeverEchoesValue() {
        Config.ConfigException e = assertThrows(Config.ConfigException.class,
                () -> Config.parse(env(), new String[] {"--bridge-url=user:secretpw@h:5672"}));
        assertFalse(e.getMessage().contains("secretpw"));
    }

    @Test
    void missingCredentialIsError() {
        Map<String, String> e = env();
        e.remove("BRIDGE_PASS");
        Config.ConfigException ex = assertThrows(Config.ConfigException.class, () -> Config.parse(e, new String[] {}));
        assertTrue(ex.getMessage().contains("BRIDGE_PASS"));
    }

    @Test
    void badPortIsError() {
        Map<String, String> e = env();
        e.put("RABBIT_PORT", "abc");
        assertThrows(Config.ConfigException.class, () -> Config.parse(e, new String[] {}));
    }

    @Test
    void scrubRemovesPassword() {
        Target t = new Target("bridge", "h", 5672, "u", "p@ss w0rd");
        assertEquals("fail xxxxx and xxxxx", t.scrub("fail p@ss w0rd and p%40ss+w0rd"));
    }
}
