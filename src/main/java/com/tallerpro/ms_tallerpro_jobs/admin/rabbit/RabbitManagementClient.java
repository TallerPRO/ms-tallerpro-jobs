package com.tallerpro.ms_tallerpro_jobs.admin.rabbit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

import java.net.URI;
import java.util.List;
import java.util.Map;

/**
 * Lectura del estado del cluster por la API HTTP de management de RabbitMQ (puerto 15672).
 *
 * AMQP permite declarar y eliminar colas, exchanges y bindings (eso lo hace RabbitAdminService con
 * AmqpAdmin), pero no listarlos: para listar hay que preguntarle al plugin de management.
 * Se configuran las URL de ambos nodos y se prueba en orden, de modo que el listado sigue
 * funcionando si uno de los dos nodos esta caido.
 */
@Component
public class RabbitManagementClient {

    private static final Logger log = LoggerFactory.getLogger(RabbitManagementClient.class);

    /** Vhost por defecto "/" codificado para la URL de la API de management. */
    private static final String VHOST = "%2F";

    private static final ParameterizedTypeReference<List<Map<String, Object>>> LISTA = new ParameterizedTypeReference<>() {};
    private static final ParameterizedTypeReference<Map<String, Object>> OBJETO = new ParameterizedTypeReference<>() {};

    private final List<String> baseUrls;
    private final RestClient restClient;

    public RabbitManagementClient(
            @Value("${tallerpro.rabbit-admin.management-urls:http://localhost:15672}") List<String> baseUrls,
            @Value("${spring.rabbitmq.username:guest}") String usuario,
            @Value("${spring.rabbitmq.password:guest}") String password,
            @Value("${tallerpro.rabbit-admin.timeout-ms:5000}") int timeoutMs) {
        this.baseUrls = baseUrls.stream().map(String::trim).filter(u -> !u.isEmpty())
                .map(u -> u.endsWith("/") ? u.substring(0, u.length() - 1) : u)
                .toList();
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(timeoutMs);
        factory.setReadTimeout(timeoutMs);
        this.restClient = RestClient.builder()
                .requestFactory(factory)
                .defaultHeaders(h -> h.setBasicAuth(usuario, password))
                .build();
    }

    public Map<String, Object> overview() {
        return get("/api/overview", OBJETO);
    }

    public List<Map<String, Object>> nodes() {
        return get("/api/nodes", LISTA);
    }

    public List<Map<String, Object>> queues() {
        return get("/api/queues/" + VHOST
                + "?columns=name,type,durable,node,messages,messages_ready,messages_unacknowledged,consumers,arguments", LISTA);
    }

    public List<Map<String, Object>> exchanges() {
        return get("/api/exchanges/" + VHOST, LISTA);
    }

    public List<Map<String, Object>> bindings() {
        return get("/api/bindings/" + VHOST, LISTA);
    }

    private <T> T get(String ruta, ParameterizedTypeReference<T> tipo) {
        RuntimeException ultimo = null;
        for (String base : baseUrls) {
            try {
                // URI ya codificada: evita que "%2F" se vuelva a codificar como "%252F".
                return restClient.get().uri(URI.create(base + ruta)).retrieve().body(tipo);
            } catch (ResourceAccessException ex) {
                log.warn("[RABBIT-ADMIN] management no responde en {}: {}", base, ex.getMessage());
                ultimo = ex;
            } catch (HttpClientErrorException.Unauthorized | HttpClientErrorException.Forbidden ex) {
                throw new RabbitAdminException(HttpStatus.BAD_GATEWAY,
                        "La API de management de RabbitMQ rechazo las credenciales del servicio", ex);
            } catch (RestClientResponseException ex) {
                log.warn("[RABBIT-ADMIN] management respondio {} en {}", ex.getStatusCode(), base);
                ultimo = ex;
            }
        }
        throw new RabbitAdminException(HttpStatus.SERVICE_UNAVAILABLE,
                "La API de management de RabbitMQ no esta disponible en ningun nodo", ultimo);
    }
}
