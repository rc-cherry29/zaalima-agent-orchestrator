
package com.zaalima.orchestrator.grpc;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.grpc.server.GlobalServerInterceptor;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@Component
@GlobalServerInterceptor
public class GrpcAuthenticationInterceptor implements ServerInterceptor {

    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of(
                    "authorization",
                    Metadata.ASCII_STRING_MARSHALLER
            );

    private final byte[] expectedToken;

    public GrpcAuthenticationInterceptor(
            @Value("${app.security.api-token}") String configuredToken) {

        if (configuredToken == null || configuredToken.isBlank()) {
            throw new IllegalStateException(
                    "API token must be configured"
            );
        }

        this.expectedToken =
                configuredToken.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call,
            Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {

        String authorization = headers.get(AUTHORIZATION_KEY);

        if (authorization == null
                || !authorization.startsWith("Bearer ")) {

            call.close(
                    Status.UNAUTHENTICATED
                            .withDescription("Missing authentication token"),
                    new Metadata()
            );

            return new ServerCall.Listener<>() {};
        }

        String suppliedToken = authorization.substring(7);

        boolean valid = MessageDigest.isEqual(
                expectedToken,
                suppliedToken.getBytes(StandardCharsets.UTF_8)
        );

        if (!valid) {
            call.close(
                    Status.UNAUTHENTICATED
                            .withDescription("Invalid authentication token"),
                    new Metadata()
            );

            return new ServerCall.Listener<>() {};
        }

        return next.startCall(call, headers);
    }
}
