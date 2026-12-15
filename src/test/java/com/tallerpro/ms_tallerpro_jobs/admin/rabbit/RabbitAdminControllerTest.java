package com.tallerpro.ms_tallerpro_jobs.admin.rabbit;

import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.BindingInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.ExchangeInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.PublishResult;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.QueueInfo;
import com.tallerpro.ms_tallerpro_jobs.service.CatalogClient;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import java.util.Arrays;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Seguridad (401/403), validacion de DTO (400) y contrato HTTP del administrador de RabbitMQ. */
@SpringBootTest(properties = {
        "tallerpro.security.jwt-enabled=true",
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration,"
                + "org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration"
})
@AutoConfigureMockMvc
@ActiveProfiles("test")
class RabbitAdminControllerTest {

    private static final String BASE = "/api/v1/admin/rabbit";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private RabbitAdminService service;

    @MockitoBean
    private JwtDecoder jwtDecoder;

    @MockitoBean
    private CatalogClient catalogClient;

    @SuppressWarnings("unchecked")
    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoBean
    private RabbitTemplate rabbitTemplate;

    private static RequestPostProcessor conRol(String... roles) {
        return jwt()
                .jwt(j -> j.claim("oid", "u-1").claim("roles", List.of(roles)))
                .authorities(Arrays.stream(roles)
                        .map(r -> (GrantedAuthority) new SimpleGrantedAuthority("ROLE_" + r))
                        .toList());
    }

    @Test
    void sinTokenRespondeUnauthorized() throws Exception {
        mockMvc.perform(get(BASE + "/queues")).andExpect(status().isUnauthorized());
        mockMvc.perform(post(BASE + "/queues").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"q.x\"}"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void rolDistintoDeAdminRespondeForbidden() throws Exception {
        for (String rol : List.of("JefeTaller", "Mecanico", "Auditor", "Cliente")) {
            mockMvc.perform(get(BASE + "/queues").with(conRol(rol))).andExpect(status().isForbidden());
        }
        verify(service, never()).listarColas();
    }

    @Test
    void adminListaColasConSuDlx() throws Exception {
        when(service.listarColas()).thenReturn(List.of(
                new QueueInfo("q.cmd.email", "quorum", true, "rabbit@rabbitmq-1", 2, 1, 1, 1, "cmd.dead.dlx", "q.cmd.email")));

        mockMvc.perform(get(BASE + "/queues").with(conRol("Admin")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("q.cmd.email"))
                .andExpect(jsonPath("$[0].type").value("quorum"))
                .andExpect(jsonPath("$[0].deadLetterExchange").value("cmd.dead.dlx"));
    }

    @Test
    void adminCreaColaConDlq() throws Exception {
        when(service.crearCola(any())).thenReturn(
                new QueueInfo("q.pagos", null, true, null, 0, 0, 0, 0, "cmd.dead.dlx", "q.pagos"));

        mockMvc.perform(post(BASE + "/queues").with(conRol("Admin"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"q.pagos\",\"deadLetterQueue\":true,\"messageTtlMs\":60000}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("q.pagos"))
                .andExpect(jsonPath("$.deadLetterRoutingKey").value("q.pagos"));
    }

    @Test
    void dtoInvalidoEsBadRequestYNoLlegaAlServicio() throws Exception {
        // nombre con espacios
        mockMvc.perform(post(BASE + "/queues").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"cola invalida\"}"))
                .andExpect(status().isBadRequest());
        // TTL bajo el minimo
        mockMvc.perform(post(BASE + "/queues").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"q.ok\",\"messageTtlMs\":5}"))
                .andExpect(status().isBadRequest());
        // tipo de exchange desconocido
        mockMvc.perform(post(BASE + "/exchanges").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"ex.ok\",\"type\":\"RANDOM\"}"))
                .andExpect(status().isBadRequest());
        // exchange sin tipo
        mockMvc.perform(post(BASE + "/exchanges").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"ex.ok\"}"))
                .andExpect(status().isBadRequest());
        // binding sin cola
        mockMvc.perform(post(BASE + "/bindings").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"exchange\":\"cmd.topic\",\"routingKey\":\"cmd.#\"}"))
                .andExpect(status().isBadRequest());

        verify(service, never()).crearCola(any());
        verify(service, never()).crearExchange(any());
        verify(service, never()).crearBinding(any());
    }

    @Test
    void adminCreaExchangeTopicYBindingConPatron() throws Exception {
        when(service.crearExchange(any())).thenReturn(new ExchangeInfo("pagos.topic", "topic", true, false, false));
        when(service.crearBinding(any())).thenReturn(new BindingInfo("pagos.topic", "q.pagos", "queue", "pago.*.rechazado"));

        mockMvc.perform(post(BASE + "/exchanges").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"pagos.topic\",\"type\":\"TOPIC\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.type").value("topic"));

        mockMvc.perform(post(BASE + "/bindings").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"exchange\":\"pagos.topic\",\"queue\":\"q.pagos\",\"routingKey\":\"pago.*.rechazado\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.routingKey").value("pago.*.rechazado"));
    }

    @Test
    void eliminarRecursoDeLaArquitecturaSinForceEsConflict() throws Exception {
        doThrow(new RabbitAdminException(HttpStatus.CONFLICT, "usa force=true"))
                .when(service).eliminarCola(eq("q.cmd.email"), eq(false));

        mockMvc.perform(delete(BASE + "/queues/q.cmd.email").with(conRol("Admin")))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value("usa force=true"));
    }

    @Test
    void eliminarBindingRespondeNoContent() throws Exception {
        mockMvc.perform(delete(BASE + "/bindings").with(conRol("Admin"))
                        .param("exchange", "pagos.topic").param("queue", "q.pagos").param("routingKey", "pago.#"))
                .andExpect(status().isNoContent());
        verify(service).eliminarBinding("pagos.topic", "q.pagos", "pago.#", false);
    }

    @Test
    void publicarMensajeDePrueba() throws Exception {
        when(service.publicar(any())).thenReturn(new PublishResult("cmd.topic", "cmd.email.demo", "m-1"));

        mockMvc.perform(post(BASE + "/publish").with(conRol("Admin")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"exchange\":\"cmd.topic\",\"routingKey\":\"cmd.email.demo\",\"payload\":\"no-es-json\"}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.messageId").value("m-1"));
    }

    @Test
    void brokerCaidoEsServiceUnavailable() throws Exception {
        when(service.listarExchanges()).thenThrow(new RabbitAdminException(HttpStatus.SERVICE_UNAVAILABLE, "RabbitMQ no esta disponible"));

        mockMvc.perform(get(BASE + "/exchanges").with(conRol("Admin")))
                .andExpect(status().isServiceUnavailable());
        verify(service, never()).eliminarExchange(anyString(), anyBoolean());
    }
}
