
package com.zaalima.orchestrator.exception;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.LocalDateTime;
import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> handleIllegalArgument(
            IllegalArgumentException exception) {

        HttpStatus status = exception.getMessage() != null
                && exception.getMessage().startsWith(
                "Agent already exists with ID:")
                ? HttpStatus.CONFLICT
                : HttpStatus.NOT_FOUND;

        Map<String, Object> errorResponse = Map.of(
                "timestamp", LocalDateTime.now().toString(),
                "status", status.value(),
                "error", status.getReasonPhrase(),
                "message", exception.getMessage()
        );

        return ResponseEntity.status(status).body(errorResponse);
    }
}
