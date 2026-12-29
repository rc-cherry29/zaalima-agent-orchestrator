package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDateTime;

@Service
public class RemoteAgentClient {

    private static final String EXECUTION_PATH =
            "/api/v1/agent/tasks/execute";

    private final HttpClient httpClient;
    private final JsonMapper jsonMapper;
    private final Duration requestTimeout;

    public RemoteAgentClient(
            JsonMapper jsonMapper,
            @Value("${agent.dispatch.connect-timeout-ms:3000}")
            long connectTimeoutMillis,
            @Value("${agent.dispatch.request-timeout-seconds:130}")
            long requestTimeoutSeconds) {

        if (connectTimeoutMillis <= 0 || requestTimeoutSeconds <= 0) {
            throw new IllegalArgumentException(
                    "HTTP timeout values must be positive"
            );
        }

        this.jsonMapper = jsonMapper;

        this.requestTimeout = Duration.ofSeconds(
                requestTimeoutSeconds
        );

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(
                        Duration.ofMillis(connectTimeoutMillis)
                )
                .build();
    }

    // Send a task to an independent remote agent.
    public RemoteTaskResponse executeTask(
            Agent agent,
            String taskId,
            String taskDescription,
            int executionDurationSeconds) {

        if (agent == null) {
            throw new IllegalArgumentException(
                    "Agent cannot be null"
            );
        }

        if (agent.getEndpoint() == null
                || agent.getEndpoint().isBlank()) {

            throw new IllegalArgumentException(
                    "Agent endpoint is missing"
            );
        }

        // Construct the remote execution URL.
        String baseUrl = agent.getEndpoint()
                .replaceAll("/+$", "");

        URI executionUri;

        try {
            executionUri = URI.create(
                    baseUrl + EXECUTION_PATH
            );

        } catch (IllegalArgumentException exception) {

            throw new IllegalStateException(
                    "Invalid agent endpoint: " + baseUrl,
                    exception
            );
        }

        String scheme = executionUri.getScheme();

        if (executionUri.getHost() == null
                || scheme == null
                || (!scheme.equalsIgnoreCase("http")
                && !scheme.equalsIgnoreCase("https"))) {

            throw new IllegalArgumentException(
                    "Agent endpoint must be a valid HTTP or HTTPS URL"
            );
        }

        // Prepare the request body.
        RemoteTaskRequest requestBody = new RemoteTaskRequest(
                taskId,
                taskDescription,
                executionDurationSeconds
        );

        try {
            String jsonBody =
                    jsonMapper.writeValueAsString(requestBody);

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(executionUri)
                    .timeout(requestTimeout)
                    .header("Content-Type", "application/json")
                    .POST(
                            HttpRequest.BodyPublishers.ofString(
                                    jsonBody
                            )
                    )
                    .build();

            System.out.println("========== REMOTE DISPATCH ==========");
            System.out.println("Agent: " + agent.getAgentName());
            System.out.println("Endpoint: " + executionUri);
            System.out.println("Task ID: " + taskId);

            // Send the HTTP request and wait for the response.
            HttpResponse<String> response = httpClient.send(
                    request,
                    HttpResponse.BodyHandlers.ofString()
            );

            if (response.statusCode() < 200
                    || response.statusCode() >= 300) {

                String errorBody = response.body() == null
                        ? ""
                        : response.body();

                if (errorBody.length() > 500) {
                    errorBody = errorBody.substring(0, 500);
                }

                throw new IllegalStateException(
                        "Remote agent returned HTTP "
                                + response.statusCode()
                                + ": " + errorBody
                );
            }

            // Convert the JSON response into a Java object.
            RemoteTaskResponse taskResponse =
                    jsonMapper.readValue(
                            response.body(),
                            RemoteTaskResponse.class
                    );

            // Verify that the response belongs to this task.
            if (taskResponse == null
                    || !taskId.equals(taskResponse.taskId())) {

                throw new IllegalStateException(
                        "Remote agent returned an invalid task response"
                );
            }

            System.out.println(
                    "Remote agent status: " + taskResponse.status()
            );

            System.out.println(
                    "========== REMOTE RESPONSE RECEIVED =========="
            );

            return taskResponse;

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Remote agent request was interrupted",
                    exception
            );

        } catch (IOException | JacksonException exception) {

            throw new IllegalStateException(
                    "Communication with remote agent failed: "
                            + exception.getMessage(),
                    exception
            );
        }
    }

    // JSON request sent to the Agent Runtime.
    public record RemoteTaskRequest(
            String taskId,
            String taskDescription,
            int executionDurationSeconds
    ) {
    }

    // JSON response received from the Agent Runtime.
    public record RemoteTaskResponse(
            String taskId,
            String agentName,
            String status,
            String result,
            LocalDateTime startedAt,
            LocalDateTime completedAt,
            long executionTimeMillis
    ) {
    }
}