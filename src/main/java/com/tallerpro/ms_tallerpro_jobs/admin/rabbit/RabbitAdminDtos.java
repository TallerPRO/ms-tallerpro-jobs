package com.tallerpro.ms_tallerpro_jobs.admin.rabbit;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

/** DTO del administrador de RabbitMQ: entrada validada y salida tipada, sin exponer clases del cliente AMQP. */
public final class RabbitAdminDtos {

    /** Nombres validos de cola y exchange: letras, digitos, '.', '_', '-' y ':', maximo 255 caracteres. */
    public static final String NAME_REGEX = "[a-zA-Z0-9._:-]{1,255}";

    /** Routing key / patron de binding: palabras separadas por '.', con los comodines '*' y '#' del exchange topic. */
    public static final String ROUTING_KEY_REGEX = "[a-zA-Z0-9._:*#-]{0,255}";

    private RabbitAdminDtos() {
    }

    // ---------- Cluster ----------

    public record NodeInfo(String name, boolean running, String type) {}

    public record ClusterInfo(String clusterName, String rabbitmqVersion, List<NodeInfo> nodes) {}

    // ---------- Colas ----------

    /** type: quorum o classic · deadLetterExchange/RoutingKey: a donde van los mensajes rechazados (DLQ). */
    public record QueueInfo(String name, String type, boolean durable, String node,
                            long messages, long messagesReady, long messagesUnacknowledged, int consumers,
                            String deadLetterExchange, String deadLetterRoutingKey) {}

    /**
     * deadLetterQueue=true crea ademas "{name}.dlq", ligada al exchange de dead letter del proyecto
     * (cmd.dead.dlx) con routing key = name, y apunta la cola principal a ese exchange.
     */
    public record CreateQueueRequest(
            @NotBlank @Pattern(regexp = NAME_REGEX, message = "nombre de cola invalido") String name,
            Boolean durable,
            boolean deadLetterQueue,
            @Min(1000) @Max(2_592_000_000L) Long messageTtlMs,
            @Min(1) @Max(10_000_000) Integer maxLength) {

        public boolean durableOrDefault() {
            return durable == null || durable;
        }
    }

    // ---------- Exchanges ----------

    public enum ExchangeType { DIRECT, TOPIC, FANOUT, HEADERS }

    public record ExchangeInfo(String name, String type, boolean durable, boolean autoDelete, boolean internal) {}

    public record CreateExchangeRequest(
            @NotBlank @Pattern(regexp = NAME_REGEX, message = "nombre de exchange invalido") String name,
            @NotNull ExchangeType type,
            Boolean durable) {

        public boolean durableOrDefault() {
            return durable == null || durable;
        }
    }

    // ---------- Bindings ----------

    public record BindingInfo(String exchange, String destination, String destinationType, String routingKey) {}

    /** routingKey: clave exacta (direct) o patron con '*' (una palabra) y '#' (cero o mas palabras) para topic. */
    public record CreateBindingRequest(
            @NotBlank @Pattern(regexp = NAME_REGEX, message = "nombre de exchange invalido") String exchange,
            @NotBlank @Pattern(regexp = NAME_REGEX, message = "nombre de cola invalido") String queue,
            @NotNull @Pattern(regexp = ROUTING_KEY_REGEX, message = "routing key invalida") String routingKey) {}

    // ---------- Publicacion de prueba ----------

    /**
     * Publica un mensaje para demostrar el ruteo (direct/topic) y la DLQ: un body que no es JSON
     * o con un "tipo" desconocido lo rechaza ms-tallerpro-notify y termina en q.cmd.*.dlq.
     */
    public record PublishRequest(
            @NotBlank @Pattern(regexp = NAME_REGEX, message = "nombre de exchange invalido") String exchange,
            @NotNull @Pattern(regexp = "[a-zA-Z0-9._:-]{0,255}", message = "routing key invalida") String routingKey,
            @NotNull @Size(max = 65_536) String payload,
            @Size(max = 20) Map<@Pattern(regexp = "[a-zA-Z0-9_-]{1,64}") String, @Size(max = 256) String> headers) {}

    public record PublishResult(String exchange, String routingKey, String messageId) {}
}
