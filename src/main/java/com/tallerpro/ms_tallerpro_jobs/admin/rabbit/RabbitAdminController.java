package com.tallerpro.ms_tallerpro_jobs.admin.rabbit;

import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.BindingInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.ClusterInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateBindingRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateExchangeRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.CreateQueueRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.ExchangeInfo;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.PublishRequest;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.PublishResult;
import com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.QueueInfo;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

import static com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.NAME_REGEX;
import static com.tallerpro.ms_tallerpro_jobs.admin.rabbit.RabbitAdminDtos.ROUTING_KEY_REGEX;

/**
 * Microservicio administrador de RabbitMQ, alojado en ms-tallerpro-jobs (dueno de la topologia de
 * comandos, igual que el administrador de Kafka). Expuesto por el gateway y el BFF en
 * /api/v1/admin/rabbit/** y restringido al rol Admin.
 */
@RestController
@RequestMapping("/api/v1/admin/rabbit")
@PreAuthorize("hasRole('Admin')")
@Tag(name = "Administrador RabbitMQ", description = "Colas, exchanges y bindings (solo Admin)")
public class RabbitAdminController {

    private final RabbitAdminService service;

    public RabbitAdminController(RabbitAdminService service) {
        this.service = service;
    }

    // ---------- Cluster ----------

    @GetMapping("/cluster")
    @Operation(summary = "Describe el cluster: nombre, version y nodos (y si estan corriendo)")
    public ClusterInfo cluster() {
        return service.describirCluster();
    }

    // ---------- Colas ----------

    @GetMapping("/queues")
    @Operation(summary = "Lista colas con tipo, mensajes (listos / sin ACK), consumidores y su dead letter exchange")
    public List<QueueInfo> listarColas() {
        return service.listarColas();
    }

    @PostMapping("/queues")
    @Operation(summary = "Crea una cola durable; con deadLetterQueue=true crea tambien su DLQ ligada a cmd.dead.dlx")
    public ResponseEntity<QueueInfo> crearCola(@Valid @RequestBody CreateQueueRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.crearCola(request));
    }

    @DeleteMapping("/queues/{name}")
    @Operation(summary = "Elimina una cola; las de la arquitectura requieren force=true")
    public ResponseEntity<Void> eliminarCola(@PathVariable @Pattern(regexp = NAME_REGEX) String name,
                                             @RequestParam(defaultValue = "false") boolean force) {
        service.eliminarCola(name, force);
        return ResponseEntity.noContent().build();
    }

    // ---------- Exchanges ----------

    @GetMapping("/exchanges")
    @Operation(summary = "Lista exchanges con su tipo (direct, topic, fanout, headers)")
    public List<ExchangeInfo> listarExchanges() {
        return service.listarExchanges();
    }

    @PostMapping("/exchanges")
    @Operation(summary = "Crea un exchange direct, topic, fanout o headers")
    public ResponseEntity<ExchangeInfo> crearExchange(@Valid @RequestBody CreateExchangeRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.crearExchange(request));
    }

    @DeleteMapping("/exchanges/{name}")
    @Operation(summary = "Elimina un exchange; los de la arquitectura requieren force=true")
    public ResponseEntity<Void> eliminarExchange(@PathVariable @Pattern(regexp = NAME_REGEX) String name,
                                                 @RequestParam(defaultValue = "false") boolean force) {
        service.eliminarExchange(name, force);
        return ResponseEntity.noContent().build();
    }

    // ---------- Bindings ----------

    @GetMapping("/bindings")
    @Operation(summary = "Lista bindings exchange -> cola con su routing key o patron")
    public List<BindingInfo> listarBindings() {
        return service.listarBindings();
    }

    @PostMapping("/bindings")
    @Operation(summary = "Liga una cola a un exchange con una routing key (direct) o un patron con * y # (topic)")
    public ResponseEntity<BindingInfo> crearBinding(@Valid @RequestBody CreateBindingRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.crearBinding(request));
    }

    @DeleteMapping("/bindings")
    @Operation(summary = "Elimina un binding; los de la arquitectura requieren force=true")
    public ResponseEntity<Void> eliminarBinding(@RequestParam @Pattern(regexp = NAME_REGEX) String exchange,
                                                @RequestParam @Pattern(regexp = NAME_REGEX) String queue,
                                                @RequestParam(defaultValue = "") @Pattern(regexp = ROUTING_KEY_REGEX) String routingKey,
                                                @RequestParam(defaultValue = "false") boolean force) {
        service.eliminarBinding(exchange, queue, routingKey, force);
        return ResponseEntity.noContent().build();
    }

    // ---------- Publicacion de prueba ----------

    @PostMapping("/publish")
    @Operation(summary = "Publica un mensaje de prueba (ruteo direct/topic y DLQ: un body invalido termina en q.cmd.*.dlq)")
    public ResponseEntity<PublishResult> publicar(@Valid @RequestBody PublishRequest request) {
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(service.publicar(request));
    }
}
