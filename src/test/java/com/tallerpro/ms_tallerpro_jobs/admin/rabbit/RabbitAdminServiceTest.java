package com.tallerpro.ms_tallerpro_jobs.admin.rabbit;

import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateBindingRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateExchangeRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateQueueRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.ExchangeType;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.PublishRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.QueueInfo;
import com.tallerpro.ms_tallerpro_jobs.config.JobsProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.ChannelCallback;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;

import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Reglas del administrador de RabbitMQ con AmqpAdmin, RabbitTemplate y la API de management simulados. */
class RabbitAdminServiceTest {

    private AmqpAdmin amqpAdmin;
    private RabbitTemplate rabbitTemplate;
    private RabbitManagementClient management;
    private RabbitAdminService service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        amqpAdmin = mock(AmqpAdmin.class);
        rabbitTemplate = mock(RabbitTemplate.class);
        management = mock(RabbitManagementClient.class);
        ObjectProvider<AmqpAdmin> adminProvider = mock(ObjectProvider.class);
        ObjectProvider<RabbitTemplate> templateProvider = mock(ObjectProvider.class);
        when(adminProvider.getIfAvailable()).thenReturn(amqpAdmin);
        when(templateProvider.getIfAvailable()).thenReturn(rabbitTemplate);

        JobsProperties props = new JobsProperties(null,
                new JobsProperties.Rabbitmq("cmd.direct", "cmd.dead.dlx", "q.cmd.email", "q.cmd.bay", "q.cmd.quote", "cmd.topic"),
                null, null, null);
        service = new RabbitAdminService(adminProvider, templateProvider, management, props,
                Set.of("cmd.direct", "cmd.topic", "cmd.dead.dlx", "q.cmd.email", "q.cmd.email.dlq"));
    }

    @SuppressWarnings("unchecked")
    private void exchangeExiste(boolean existe) {
        if (existe) {
            when(rabbitTemplate.execute(any(ChannelCallback.class))).thenReturn(true);
        } else {
            when(rabbitTemplate.execute(any(ChannelCallback.class)))
                    .thenThrow(new AmqpIOException(new IOException("NOT_FOUND - no exchange")));
        }
    }

    // ---------- Colas ----------

    @Test
    void crearColaConDlqDeclaraLaDlqSuBindingYApuntaLaPrincipalAlDlx() {
        when(amqpAdmin.getQueueInfo("q.pagos")).thenReturn(null);

        QueueInfo info = service.crearCola(new CreateQueueRequest("q.pagos", null, true, 60_000L, null));

        ArgumentCaptor<Queue> colas = ArgumentCaptor.forClass(Queue.class);
        verify(amqpAdmin, org.mockito.Mockito.times(2)).declareQueue(colas.capture());
        Queue dlq = colas.getAllValues().get(0);
        Queue principal = colas.getAllValues().get(1);
        assertThat(dlq.getName()).isEqualTo("q.pagos.dlq");
        assertThat(principal.getName()).isEqualTo("q.pagos");
        assertThat(principal.isDurable()).isTrue();
        assertThat(principal.getArguments())
                .containsEntry("x-dead-letter-exchange", "cmd.dead.dlx")
                .containsEntry("x-dead-letter-routing-key", "q.pagos")
                .containsEntry("x-message-ttl", 60_000L);

        ArgumentCaptor<Binding> binding = ArgumentCaptor.forClass(Binding.class);
        verify(amqpAdmin).declareBinding(binding.capture());
        assertThat(binding.getValue().getExchange()).isEqualTo("cmd.dead.dlx");
        assertThat(binding.getValue().getDestination()).isEqualTo("q.pagos.dlq");
        assertThat(binding.getValue().getRoutingKey()).isEqualTo("q.pagos");
        assertThat(info.deadLetterExchange()).isEqualTo("cmd.dead.dlx");
    }

    @Test
    void crearColaQueYaExisteEsConflict() {
        when(amqpAdmin.getQueueInfo("q.cmd.bay")).thenReturn(new QueueInformation("q.cmd.bay", 0, 1));

        assertThatThrownBy(() -> service.crearCola(new CreateQueueRequest("q.cmd.bay", true, false, null, null)))
                .isInstanceOf(RabbitAdminException.class)
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.CONFLICT);
        verify(amqpAdmin, never()).declareQueue(any());
    }

    @Test
    void nombresReservadosAmqNoSeAdministran() {
        assertThatThrownBy(() -> service.crearCola(new CreateQueueRequest("amq.mia", true, false, null, null)))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThatThrownBy(() -> service.eliminarExchange("amq.topic", true))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void eliminarColaDeLaArquitecturaExigeForce() {
        assertThatThrownBy(() -> service.eliminarCola("q.cmd.email", false))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.CONFLICT);
        verify(amqpAdmin, never()).deleteQueue(anyString(), anyBoolean(), anyBoolean());

        when(amqpAdmin.getQueueInfo("q.cmd.email")).thenReturn(new QueueInformation("q.cmd.email", 0, 1));
        service.eliminarCola("q.cmd.email", true);
        verify(amqpAdmin).deleteQueue("q.cmd.email", false, false);
    }

    @Test
    void eliminarColaInexistenteEsNotFound() {
        when(amqpAdmin.getQueueInfo("q.nada")).thenReturn(null);

        assertThatThrownBy(() -> service.eliminarCola("q.nada", false))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void brokerCaidoEsServiceUnavailable() {
        when(amqpAdmin.getQueueInfo("q.x")).thenThrow(new AmqpConnectException(new ConnectException("refused")));

        assertThatThrownBy(() -> service.eliminarCola("q.x", false))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    // ---------- Exchanges ----------

    @Test
    void crearExchangeTopic() {
        exchangeExiste(false);

        service.crearExchange(new CreateExchangeRequest("pagos.topic", ExchangeType.TOPIC, null));

        ArgumentCaptor<Exchange> ex = ArgumentCaptor.forClass(Exchange.class);
        verify(amqpAdmin).declareExchange(ex.capture());
        assertThat(ex.getValue().getName()).isEqualTo("pagos.topic");
        assertThat(ex.getValue().getType()).isEqualTo("topic");
        assertThat(ex.getValue().isDurable()).isTrue();
    }

    @Test
    void crearExchangeQueYaExisteEsConflict() {
        exchangeExiste(true);

        assertThatThrownBy(() -> service.crearExchange(new CreateExchangeRequest("cmd.direct", ExchangeType.DIRECT, true)))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.CONFLICT);
        verify(amqpAdmin, never()).declareExchange(any());
    }

    @Test
    void eliminarExchangeDeLaArquitecturaExigeForce() {
        assertThatThrownBy(() -> service.eliminarExchange("cmd.topic", false))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.CONFLICT);
        verify(amqpAdmin, never()).deleteExchange(anyString());
    }

    // ---------- Bindings ----------

    @Test
    void crearBindingConPatronTopic() {
        exchangeExiste(true);
        when(amqpAdmin.getQueueInfo("q.cmd.email")).thenReturn(new QueueInformation("q.cmd.email", 0, 1));

        service.crearBinding(new CreateBindingRequest("cmd.topic", "q.cmd.email", "cmd.email.urgente.#"));

        ArgumentCaptor<Binding> b = ArgumentCaptor.forClass(Binding.class);
        verify(amqpAdmin).declareBinding(b.capture());
        assertThat(b.getValue().getExchange()).isEqualTo("cmd.topic");
        assertThat(b.getValue().getDestination()).isEqualTo("q.cmd.email");
        assertThat(b.getValue().getRoutingKey()).isEqualTo("cmd.email.urgente.#");
    }

    @Test
    void crearBindingAColaInexistenteEsNotFound() {
        exchangeExiste(true);
        when(amqpAdmin.getQueueInfo("q.nada")).thenReturn(null);

        assertThatThrownBy(() -> service.crearBinding(new CreateBindingRequest("cmd.topic", "q.nada", "x")))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.NOT_FOUND);
        verify(amqpAdmin, never()).declareBinding(any());
    }

    @Test
    void eliminarBindingDeLaArquitecturaExigeForce() {
        assertThatThrownBy(() -> service.eliminarBinding("cmd.direct", "q.cmd.email", "q.cmd.email", false))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.CONFLICT);
        verify(amqpAdmin, never()).removeBinding(any());
    }

    // ---------- Listados (API de management) ----------

    @Test
    void listarColasMapeaLaRespuestaDeManagement() {
        when(management.queues()).thenReturn(List.of(Map.of(
                "name", "q.cmd.email", "type", "quorum", "durable", true, "node", "rabbit@rabbitmq-1",
                "messages", 3, "messages_ready", 2, "messages_unacknowledged", 1, "consumers", 1,
                "arguments", Map.of("x-dead-letter-exchange", "cmd.dead.dlx", "x-dead-letter-routing-key", "q.cmd.email"))));

        QueueInfo q = service.listarColas().get(0);

        assertThat(q.type()).isEqualTo("quorum");
        assertThat(q.messagesReady()).isEqualTo(2);
        assertThat(q.messagesUnacknowledged()).isEqualTo(1);
        assertThat(q.deadLetterExchange()).isEqualTo("cmd.dead.dlx");
    }

    @Test
    void listarOmiteElDefaultExchangeYSusBindingsImplicitos() {
        when(management.exchanges()).thenReturn(List.of(
                Map.of("name", "", "type", "direct", "durable", true),
                Map.of("name", "cmd.topic", "type", "topic", "durable", true)));
        when(management.bindings()).thenReturn(List.of(
                Map.of("source", "", "destination", "q.cmd.email", "destination_type", "queue", "routing_key", "q.cmd.email"),
                Map.of("source", "cmd.topic", "destination", "q.cmd.email", "destination_type", "queue", "routing_key", "cmd.email.#")));

        assertThat(service.listarExchanges()).extracting("name").containsExactly("cmd.topic");
        assertThat(service.listarBindings()).extracting("routingKey").containsExactly("cmd.email.#");
    }

    // ---------- Publicacion ----------

    @Test
    void publicarEnviaTextoConEventIdYHeaders() {
        exchangeExiste(true);

        service.publicar(new PublishRequest("cmd.topic", "cmd.email.demo", "no-es-json", Map.of("origen", "demo")));

        ArgumentCaptor<Message> msg = ArgumentCaptor.forClass(Message.class);
        verify(rabbitTemplate).send(eq("cmd.topic"), eq("cmd.email.demo"), msg.capture());
        assertThat(new String(msg.getValue().getBody(), StandardCharsets.UTF_8)).isEqualTo("no-es-json");
        assertThat(msg.getValue().getMessageProperties().getContentType()).isEqualTo("text/plain");
        assertThat((String) msg.getValue().getMessageProperties().getHeader("eventId")).isNotBlank();
        assertThat((String) msg.getValue().getMessageProperties().getHeader("origen")).isEqualTo("demo");
    }

    @Test
    void publicarEnExchangeInexistenteEsNotFound() {
        exchangeExiste(false);

        assertThatThrownBy(() -> service.publicar(new PublishRequest("no.existe", "k", "x", null)))
                .extracting(e -> ((RabbitAdminException) e).getStatus()).isEqualTo(HttpStatus.NOT_FOUND);
        verify(rabbitTemplate, never()).send(anyString(), anyString(), any(Message.class));
    }
}
