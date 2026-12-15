package com.tallerpro.ms_tallerpro_jobs.admin.rabbit;

import org.springframework.http.HttpStatus;

/** Error del administrador de RabbitMQ ya traducido a un codigo HTTP (lo resuelve GlobalExceptionHandler). */
public class RabbitAdminException extends RuntimeException {

    private final HttpStatus status;

    public RabbitAdminException(HttpStatus status, String message) {
        super(message);
        this.status = status;
    }

    public RabbitAdminException(HttpStatus status, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
    }

    public HttpStatus getStatus() {
        return status;
    }
}
