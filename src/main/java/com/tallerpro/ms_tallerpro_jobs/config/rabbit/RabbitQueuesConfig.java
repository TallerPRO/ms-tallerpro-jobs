package com.tallerpro.ms_tallerpro_jobs.config.rabbit;

import com.tallerpro.ms_tallerpro_jobs.config.JobsProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Colas de trabajo (q.cmd.email, q.cmd.bay, q.cmd.quote) y sus Dead Letter Queues (*.dlq).
 * Cada cola principal apunta a cmd.dead.dlx con routing key = su propio nombre: un mensaje
 * rechazado sin reencolar (NACK requeue=false en ms-tallerpro-notify) termina en su DLQ.
 * En produccion son colas quorum (replicadas en los 2 nodos) por default_queue_type.
 */
@Configuration
public class RabbitQueuesConfig {

    static final String SUFIJO_DLQ = ".dlq";

    @Bean
    public Queue emailQueue(JobsProperties properties) {
        return colaConDlq(properties.rabbitmq().queueEmail(), properties.rabbitmq().exchangeDlx());
    }

    @Bean
    public Queue bayQueue(JobsProperties properties) {
        return colaConDlq(properties.rabbitmq().queueBay(), properties.rabbitmq().exchangeDlx());
    }

    @Bean
    public Queue quoteQueue(JobsProperties properties) {
        return colaConDlq(properties.rabbitmq().queueQuote(), properties.rabbitmq().exchangeDlx());
    }

    @Bean
    public Queue emailDeadLetterQueue(JobsProperties properties) {
        return QueueBuilder.durable(properties.rabbitmq().queueEmail() + SUFIJO_DLQ).build();
    }

    @Bean
    public Queue bayDeadLetterQueue(JobsProperties properties) {
        return QueueBuilder.durable(properties.rabbitmq().queueBay() + SUFIJO_DLQ).build();
    }

    @Bean
    public Queue quoteDeadLetterQueue(JobsProperties properties) {
        return QueueBuilder.durable(properties.rabbitmq().queueQuote() + SUFIJO_DLQ).build();
    }

    private static Queue colaConDlq(String nombre, String dlx) {
        return QueueBuilder.durable(nombre)
                .withArgument("x-dead-letter-exchange", dlx)
                .withArgument("x-dead-letter-routing-key", nombre)
                .build();
    }
}
