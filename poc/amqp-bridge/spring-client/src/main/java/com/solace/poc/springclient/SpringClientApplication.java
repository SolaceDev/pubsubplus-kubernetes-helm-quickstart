package com.solace.poc.springclient;

import java.util.List;
import java.util.regex.Pattern;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.context.annotation.Bean;

/**
 * Runs identical Spring AMQP scenarios against a real RabbitMQ and against the Solace AMQP bridge and prints a
 * side-by-side verdict table. Exit code: 0 all good, 1 on any MISMATCH or any RabbitMQ failure, 2 bad configuration.
 * Credentials come only from RABBIT_USER, RABBIT_PASS, BRIDGE_USER and BRIDGE_PASS and are never printed.
 */
@SpringBootApplication(exclude = RabbitAutoConfiguration.class) // each scenario builds its own connection factory
public class SpringClientApplication {
    public static void main(String[] args) {
        System.exit(SpringApplication.exit(SpringApplication.run(SpringClientApplication.class, args)));
    }

    @Bean
    ComparisonRunner comparisonRunner() {
        return new ComparisonRunner();
    }

    static class ComparisonRunner implements CommandLineRunner, ExitCodeGenerator {
        private int exit = 0;

        @Override
        public void run(String... args) {
            Config cfg;
            try {
                cfg = Config.parse(System.getenv(), args);
            } catch (Config.ConfigException e) {
                System.err.println(e.getMessage());
                exit = 2;
                return;
            }
            List<Scenario> scenarios = Scenarios.all().stream()
                    .filter(s -> cfg.only() == null || cfg.only().matcher(s.id()).find())
                    .toList();
            System.out.printf("run %s: %d scenarios, rabbitmq=%s:%d bridge=%s:%d%n%n", Ctx.RUN_ID, scenarios.size(),
                    cfg.rabbit().host(), cfg.rabbit().port(), cfg.bridge().host(), cfg.bridge().port());
            List<Report.Row> rows = Runner.compare(scenarios, cfg.rabbit(), cfg.bridge(), Runner.TIMEOUT_SECONDS);
            System.out.print(Report.table(rows));
            System.out.println();
            System.out.println(Report.summary(rows));
            exit = Report.exitCode(rows);
        }

        @Override
        public int getExitCode() {
            return exit;
        }
    }
}
