package com.tallerpro.ms_tallerpro_jobs.config.rabbit;

import com.tallerpro.ms_tallerpro_jobs.config.JobsProperties;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Exchanges de la topologia de comandos (ADR-06). Los nombres salen de tallerpro.jobs.rabbitmq.*
 * en application.yml.
 *
 * - cmd.direct (direct): ruteo exacto, routing key = nombre de la cola. Lo usa el publicador Outbox.
 * - cmd.topic (topic): ruteo por patron ("cmd.email.#" acepta cmd.email.orden-creada, cmd.email.x.y, ...). Sirve para comandos
 *   operativos que pueden ir a una o varias colas segun la clave (ver RabbitBindingsConfig).
 * - cmd.dead.dlx (direct): dead letter exchange; recibe lo que los consumidores rechazan.
 */
@Configuration
public class RabbitExchangesConfig {

    @Bean
    public DirectExchange cmdExchange(JobsProperties properties) {
        return new DirectExchange(properties.rabbitmq().exchangeCmd(), true, false);
    }

    @Bean
    public TopicExchange cmdTopicExchange(JobsProperties properties) {
        return new TopicExchange(properties.rabbitmq().exchangeTopic(), true, false);
    }

    @Bean
    public DirectExchange cmdDeadLetterExchange(JobsProperties properties) {
        return new DirectExchange(properties.rabbitmq().exchangeDlx(), true, false);
    }
}
