package com.tallerpro.ms_tallerpro_jobs.config.rabbit;

import com.tallerpro.ms_tallerpro_jobs.config.JobsProperties;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Bindings entre los exchanges (RabbitExchangesConfig) y las colas (RabbitQueuesConfig).
 *
 * - cmd.direct: routing key = nombre de la cola (q.cmd.email -> q.cmd.email).
 * - cmd.topic: patron "cmd.{canal}.#" -> la cola del canal. Ejemplos de routing key:
 *     cmd.email.orden-creada -> q.cmd.email
 *     cmd.quote.urgente      -> q.cmd.quote
 * - cmd.dead.dlx: routing key = nombre de la cola principal -> su DLQ.
 */
@Configuration
public class RabbitBindingsConfig {

    // ---------- cmd.direct ----------

    @Bean
    public Binding bindEmailQueue(Queue emailQueue, DirectExchange cmdExchange, JobsProperties properties) {
        return BindingBuilder.bind(emailQueue).to(cmdExchange).with(properties.rabbitmq().queueEmail());
    }

    @Bean
    public Binding bindBayQueue(Queue bayQueue, DirectExchange cmdExchange, JobsProperties properties) {
        return BindingBuilder.bind(bayQueue).to(cmdExchange).with(properties.rabbitmq().queueBay());
    }

    @Bean
    public Binding bindQuoteQueue(Queue quoteQueue, DirectExchange cmdExchange, JobsProperties properties) {
        return BindingBuilder.bind(quoteQueue).to(cmdExchange).with(properties.rabbitmq().queueQuote());
    }

    // ---------- cmd.topic ----------

    @Bean
    public Binding bindEmailTopic(Queue emailQueue, TopicExchange cmdTopicExchange) {
        return BindingBuilder.bind(emailQueue).to(cmdTopicExchange).with("cmd.email.#");
    }

    @Bean
    public Binding bindBayTopic(Queue bayQueue, TopicExchange cmdTopicExchange) {
        return BindingBuilder.bind(bayQueue).to(cmdTopicExchange).with("cmd.bay.#");
    }

    @Bean
    public Binding bindQuoteTopic(Queue quoteQueue, TopicExchange cmdTopicExchange) {
        return BindingBuilder.bind(quoteQueue).to(cmdTopicExchange).with("cmd.quote.#");
    }

    // ---------- cmd.dead.dlx -> DLQ ----------

    @Bean
    public Binding bindEmailDlq(Queue emailDeadLetterQueue, DirectExchange cmdDeadLetterExchange, JobsProperties properties) {
        return BindingBuilder.bind(emailDeadLetterQueue).to(cmdDeadLetterExchange).with(properties.rabbitmq().queueEmail());
    }

    @Bean
    public Binding bindBayDlq(Queue bayDeadLetterQueue, DirectExchange cmdDeadLetterExchange, JobsProperties properties) {
        return BindingBuilder.bind(bayDeadLetterQueue).to(cmdDeadLetterExchange).with(properties.rabbitmq().queueBay());
    }

    @Bean
    public Binding bindQuoteDlq(Queue quoteDeadLetterQueue, DirectExchange cmdDeadLetterExchange, JobsProperties properties) {
        return BindingBuilder.bind(quoteDeadLetterQueue).to(cmdDeadLetterExchange).with(properties.rabbitmq().queueQuote());
    }
}
