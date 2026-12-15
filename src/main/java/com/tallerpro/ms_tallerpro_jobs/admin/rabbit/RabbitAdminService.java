package com.tallerpro.ms_tallerpro_jobs.admin.rabbit;

import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.BindingInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.ClusterInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateBindingRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateExchangeRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateQueueRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.ExchangeInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.NodeInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.PublishRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.PublishResult;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.QueueInfo;
import com.tallerpro.ms_tallerpro_jobs.config.JobsProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.HeadersExchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageBuilderSupport;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Administrador de RabbitMQ: crear, listar y eliminar colas, exchanges y bindings, y publicar
 * mensajes de prueba para demostrar el ruteo y la DLQ.
 *
 * - Crear/eliminar: AmqpAdmin (protocolo AMQP), con la misma conexion que usa el publicador Outbox.
 * - Listar: API HTTP de management (RabbitManagementClient), porque AMQP no permite listar.
 *
 * Los recursos de la arquitectura (cmd.direct, cmd.topic, cmd.dead.dlx, q.cmd.* y sus DLQ) solo se
 * eliminan con force=true, y los reservados de RabbitMQ (prefijo "amq.") nunca. Cada operacion que
 * modifica el broker queda en el log con el usuario que la ejecuto.
 */
@Service
public class RabbitAdminService {

    private static final Logger log = LoggerFactory.getLogger(RabbitAdminService.class);

    static final String PREFIJO_RESERVADO = "amq.";
    static final String SUFIJO_DLQ = ".dlq";

    private final ObjectProvider<AmqpAdmin> amqpAdminProvider;
    private final ObjectProvider<RabbitTemplate> rabbitTemplateProvider;
    private final RabbitManagementClient management;
    private final String exchangeDlx;
    private final Set<String> protegidos;

    public RabbitAdminService(ObjectProvider<AmqpAdmin> amqpAdminProvider,
                              ObjectProvider<RabbitTemplate> rabbitTemplateProvider,
                              RabbitManagementClient management,
                              JobsProperties properties,
                              @Value("${tallerpro.rabbit-admin.protected:cmd.direct,cmd.topic,cmd.dead.dlx,q.cmd.email,q.cmd.bay,q.cmd.quote,q.cmd.email.dlq,q.cmd.bay.dlq,q.cmd.quote.dlq}")
                              Set<String> protegidos) {
        this.amqpAdminProvider = amqpAdminProvider;
        this.rabbitTemplateProvider = rabbitTemplateProvider;
        this.management = management;
        this.exchangeDlx = properties.rabbitmq().exchangeDlx();
        this.protegidos = Set.copyOf(protegidos);
    }

    // =====================================================================
    // Cluster
    // =====================================================================

    public ClusterInfo describirCluster() {
        Map<String, Object> overview = management.overview();
        List<NodeInfo> nodos = management.nodes().stream()
                .map(n -> new NodeInfo(texto(n.get("name")), booleano(n.get("running")), texto(n.get("type"))))
                .sorted(Comparator.comparing(NodeInfo::name))
                .toList();
        return new ClusterInfo(texto(overview.get("cluster_name")), texto(overview.get("rabbitmq_version")), nodos);
    }

    // =====================================================================
    // Colas
    // =====================================================================

    public List<QueueInfo> listarColas() {
        return management.queues().stream()
                .map(RabbitAdminService::cola)
                .sorted(Comparator.comparing(QueueInfo::name))
                .toList();
    }

    public QueueInfo crearCola(CreateQueueRequest req) {
        String nombre = req.name();
        validarNoReservado(nombre);
        if (req.deadLetterQueue() && nombre.endsWith(SUFIJO_DLQ)) {
            throw new RabbitAdminException(HttpStatus.BAD_REQUEST, "Una cola '*" + SUFIJO_DLQ + "' no puede tener su propia DLQ");
        }
        if (existeCola(nombre)) {
            throw new RabbitAdminException(HttpStatus.CONFLICT, "La cola '" + nombre + "' ya existe");
        }

        QueueBuilder builder = req.durableOrDefault() ? QueueBuilder.durable(nombre) : QueueBuilder.nonDurable(nombre);
        if (req.messageTtlMs() != null) {
            builder.withArgument("x-message-ttl", req.messageTtlMs());
        }
        if (req.maxLength() != null) {
            builder.withArgument("x-max-length", req.maxLength());
        }

        ejecutar(() -> {
            AmqpAdmin admin = admin();
            if (req.deadLetterQueue()) {
                // La DLQ cuelga del exchange de dead letter del proyecto, con routing key = cola principal.
                DirectExchange dlx = new DirectExchange(exchangeDlx, true, false);
                Queue dlq = QueueBuilder.durable(nombre + SUFIJO_DLQ).build();
                admin.declareExchange(dlx);
                admin.declareQueue(dlq);
                admin.declareBinding(new Binding(dlq.getName(), Binding.DestinationType.QUEUE, dlx.getName(), nombre, null));
                builder.withArgument("x-dead-letter-exchange", exchangeDlx)
                        .withArgument("x-dead-letter-routing-key", nombre);
            }
            admin.declareQueue(builder.build());
        }, "crear la cola '" + nombre + "'");

        log.info("[RABBIT-ADMIN] {} creo la cola '{}' (durable={}, dlq={}, ttlMs={}, maxLength={})",
                actor(), nombre, req.durableOrDefault(), req.deadLetterQueue(), req.messageTtlMs(), req.maxLength());
        return new QueueInfo(nombre, null, req.durableOrDefault(), null, 0, 0, 0, 0,
                req.deadLetterQueue() ? exchangeDlx : null, req.deadLetterQueue() ? nombre : null);
    }

    public void eliminarCola(String nombre, boolean force) {
        validarNoReservado(nombre);
        validarNoProtegido(nombre, force, "la cola");
        if (!existeCola(nombre)) {
            throw new RabbitAdminException(HttpStatus.NOT_FOUND, "La cola '" + nombre + "' no existe");
        }
        ejecutar(() -> admin().deleteQueue(nombre, false, false), "eliminar la cola '" + nombre + "'");
        log.warn("[RABBIT-ADMIN] {} elimino la cola '{}' (force={})", actor(), nombre, force);
    }

    // =====================================================================
    // Exchanges
    // =====================================================================

    public List<ExchangeInfo> listarExchanges() {
        return management.exchanges().stream()
                .filter(e -> !texto(e.get("name")).isEmpty())   // el default exchange ("") no se administra
                .map(e -> new ExchangeInfo(texto(e.get("name")), texto(e.get("type")), booleano(e.get("durable")),
                        booleano(e.get("auto_delete")), booleano(e.get("internal"))))
                .sorted(Comparator.comparing(ExchangeInfo::name))
                .toList();
    }

    public ExchangeInfo crearExchange(CreateExchangeRequest req) {
        String nombre = req.name();
        validarNoReservado(nombre);
        if (existeExchange(nombre)) {
            throw new RabbitAdminException(HttpStatus.CONFLICT, "El exchange '" + nombre + "' ya existe");
        }
        boolean durable = req.durableOrDefault();
        Exchange exchange = switch (req.type()) {
            case DIRECT -> new DirectExchange(nombre, durable, false);
            case TOPIC -> new TopicExchange(nombre, durable, false);
            case FANOUT -> new FanoutExchange(nombre, durable, false);
            case HEADERS -> new HeadersExchange(nombre, durable, false);
        };
        ejecutar(() -> admin().declareExchange(exchange), "crear el exchange '" + nombre + "'");
        log.info("[RABBIT-ADMIN] {} creo el exchange '{}' (tipo={}, durable={})", actor(), nombre, exchange.getType(), durable);
        return new ExchangeInfo(nombre, exchange.getType(), durable, false, false);
    }

    public void eliminarExchange(String nombre, boolean force) {
        validarNoReservado(nombre);
        validarNoProtegido(nombre, force, "el exchange");
        if (!existeExchange(nombre)) {
            throw new RabbitAdminException(HttpStatus.NOT_FOUND, "El exchange '" + nombre + "' no existe");
        }
        ejecutar(() -> admin().deleteExchange(nombre), "eliminar el exchange '" + nombre + "'");
        log.warn("[RABBIT-ADMIN] {} elimino el exchange '{}' (force={})", actor(), nombre, force);
    }

    // =====================================================================
    // Bindings
    // =====================================================================

    public List<BindingInfo> listarBindings() {
        return management.bindings().stream()
                .filter(b -> !texto(b.get("source")).isEmpty())   // bindings implicitos del default exchange
                .map(b -> new BindingInfo(texto(b.get("source")), texto(b.get("destination")),
                        texto(b.get("destination_type")), texto(b.get("routing_key"))))
                .sorted(Comparator.comparing(BindingInfo::exchange).thenComparing(BindingInfo::destination))
                .toList();
    }

    public BindingInfo crearBinding(CreateBindingRequest req) {
        validarNoReservado(req.exchange());
        validarExisten(req.exchange(), req.queue());
        ejecutar(() -> admin().declareBinding(binding(req.exchange(), req.queue(), req.routingKey())),
                "crear el binding " + req.exchange() + " -> " + req.queue());
        log.info("[RABBIT-ADMIN] {} creo el binding '{}' -> '{}' (routingKey='{}')",
                actor(), req.exchange(), req.queue(), req.routingKey());
        return new BindingInfo(req.exchange(), req.queue(), "queue", req.routingKey());
    }

    public void eliminarBinding(String exchange, String cola, String routingKey, boolean force) {
        validarNoReservado(exchange);
        if (protegidos.contains(exchange) && protegidos.contains(cola) && !force) {
            throw new RabbitAdminException(HttpStatus.CONFLICT,
                    "El binding '" + exchange + "' -> '" + cola + "' es parte de la arquitectura: usa force=true para eliminarlo");
        }
        validarExisten(exchange, cola);
        ejecutar(() -> admin().removeBinding(binding(exchange, cola, routingKey)),
                "eliminar el binding " + exchange + " -> " + cola);
        log.warn("[RABBIT-ADMIN] {} elimino el binding '{}' -> '{}' (routingKey='{}', force={})",
                actor(), exchange, cola, routingKey, force);
    }

    // =====================================================================
    // Publicacion de prueba
    // =====================================================================

    public PublishResult publicar(PublishRequest req) {
        if (!existeExchange(req.exchange())) {
            throw new RabbitAdminException(HttpStatus.NOT_FOUND, "El exchange '" + req.exchange() + "' no existe");
        }
        String messageId = UUID.randomUUID().toString();
        MessageBuilderSupport<Message> builder = MessageBuilder.withBody(req.payload().getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_TEXT_PLAIN)
                .setContentEncoding(StandardCharsets.UTF_8.name())
                .setMessageId(messageId)
                // notify usa la cabecera eventId para deduplicar; se puede fijar desde headers.
                .setHeader("eventId", messageId);
        if (req.headers() != null) {
            req.headers().forEach(builder::setHeader);
        }
        Message mensaje = builder.build();
        ejecutar(() -> template().send(req.exchange(), req.routingKey(), mensaje),
                "publicar en '" + req.exchange() + "'");
        log.info("[RABBIT-ADMIN] {} publico un mensaje de prueba en '{}' (routingKey='{}', messageId={})",
                actor(), req.exchange(), req.routingKey(), messageId);
        return new PublishResult(req.exchange(), req.routingKey(), messageId);
    }

    // =====================================================================
    // Apoyo
    // =====================================================================

    private void validarNoReservado(String nombre) {
        if (nombre.startsWith(PREFIJO_RESERVADO)) {
            throw new RabbitAdminException(HttpStatus.BAD_REQUEST,
                    "Los nombres con prefijo '" + PREFIJO_RESERVADO + "' estan reservados por RabbitMQ");
        }
    }

    private void validarNoProtegido(String nombre, boolean force, String que) {
        if (protegidos.contains(nombre) && !force) {
            throw new RabbitAdminException(HttpStatus.CONFLICT,
                    "'" + nombre + "' es parte de la arquitectura: usa force=true para eliminar " + que);
        }
    }

    private void validarExisten(String exchange, String cola) {
        if (!existeExchange(exchange)) {
            throw new RabbitAdminException(HttpStatus.NOT_FOUND, "El exchange '" + exchange + "' no existe");
        }
        if (!existeCola(cola)) {
            throw new RabbitAdminException(HttpStatus.NOT_FOUND, "La cola '" + cola + "' no existe");
        }
    }

    private boolean existeCola(String nombre) {
        try {
            return admin().getQueueInfo(nombre) != null;
        } catch (AmqpConnectException ex) {
            throw sinBroker(ex);
        }
    }

    /** Declaracion pasiva: falla (404 de AMQP) si el exchange no existe, sin crearlo. */
    private boolean existeExchange(String nombre) {
        try {
            return Boolean.TRUE.equals(template().execute(canal -> {
                canal.exchangeDeclarePassive(nombre);
                return true;
            }));
        } catch (AmqpConnectException ex) {
            throw sinBroker(ex);
        } catch (AmqpException ex) {
            return false;
        }
    }

    private void ejecutar(Runnable accion, String descripcion) {
        try {
            accion.run();
        } catch (AmqpConnectException ex) {
            throw sinBroker(ex);
        } catch (AmqpException ex) {
            // Tipico: PRECONDITION_FAILED al redeclarar con otros argumentos, o ACCESS_REFUSED.
            log.warn("[RABBIT-ADMIN] RabbitMQ rechazo {}: {}", descripcion, ex.getMessage());
            throw new RabbitAdminException(HttpStatus.CONFLICT, "RabbitMQ rechazo " + descripcion + ": " + causa(ex), ex);
        }
    }

    private static Binding binding(String exchange, String cola, String routingKey) {
        return new Binding(cola, Binding.DestinationType.QUEUE, exchange, routingKey, null);
    }

    private static RabbitAdminException sinBroker(Exception ex) {
        return new RabbitAdminException(HttpStatus.SERVICE_UNAVAILABLE, "RabbitMQ no esta disponible", ex);
    }

    private AmqpAdmin admin() {
        AmqpAdmin admin = amqpAdminProvider.getIfAvailable();
        if (admin == null) {
            throw new RabbitAdminException(HttpStatus.SERVICE_UNAVAILABLE, "RabbitMQ no esta configurado en este servicio");
        }
        return admin;
    }

    private RabbitTemplate template() {
        RabbitTemplate template = rabbitTemplateProvider.getIfAvailable();
        if (template == null) {
            throw new RabbitAdminException(HttpStatus.SERVICE_UNAVAILABLE, "RabbitMQ no esta configurado en este servicio");
        }
        return template;
    }

    private static String actor() {
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        return auth != null ? auth.getName() : "desconocido";
    }

    private static String causa(Throwable ex) {
        Throwable t = ex;
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t.getMessage() != null ? t.getMessage() : ex.getMessage();
    }

    @SuppressWarnings("unchecked")
    private static QueueInfo cola(Map<String, Object> q) {
        Map<String, Object> args = q.get("arguments") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        return new QueueInfo(texto(q.get("name")), texto(q.get("type")), booleano(q.get("durable")), texto(q.get("node")),
                numero(q.get("messages")), numero(q.get("messages_ready")), numero(q.get("messages_unacknowledged")),
                (int) numero(q.get("consumers")),
                args.get("x-dead-letter-exchange") == null ? null : texto(args.get("x-dead-letter-exchange")),
                args.get("x-dead-letter-routing-key") == null ? null : texto(args.get("x-dead-letter-routing-key")));
    }

    private static String texto(Object valor) {
        return valor == null ? "" : valor.toString();
    }

    private static boolean booleano(Object valor) {
        return valor instanceof Boolean b ? b : Boolean.parseBoolean(texto(valor));
    }

    private static long numero(Object valor) {
        return valor instanceof Number n ? n.longValue() : 0L;
    }
}
