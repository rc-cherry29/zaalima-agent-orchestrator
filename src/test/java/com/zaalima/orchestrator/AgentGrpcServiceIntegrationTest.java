
package com.zaalima.orchestrator;

import com.zaalima.orchestrator.grpc.AgentRegistrationRequest;
import com.zaalima.orchestrator.grpc.AgentRegistrationResponse;
import com.zaalima.orchestrator.grpc.AgentServiceGrpc;
import com.zaalima.orchestrator.messaging.AgentEventPublisher;
import com.zaalima.orchestrator.repository.AgentRepository;

import io.grpc.CallCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.CallCredentials.RequestInfo;
import io.grpc.CallCredentials.MetadataApplier;
import java.util.UUID;
import java.util.concurrent.Executor;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "app.security.api-token=Zaalima-Change-This-To-A-Long-Random-Secret",
                "app.redis.listener.enabled=false",
                "spring.grpc.server.port=9092"
        }
)
class AgentGrpcServiceIntegrationTest {

    private static ManagedChannel channel;

    private static AgentServiceGrpc.AgentServiceBlockingStub blockingStub;

    private static AgentServiceGrpc.AgentServiceBlockingStub unauthenticatedStub;

    private static final String TEST_TOKEN =
            "Zaalima-Change-This-To-A-Long-Random-Secret";

    @Autowired
    private AgentRepository agentRepository;

    @MockitoBean
    private AgentEventPublisher agentEventPublisher;

    private static CallCredentials testCredentials(String token) {
        return new CallCredentials() {

            @Override
            public void applyRequestMetadata(
                    RequestInfo requestInfo,
                    Executor appExecutor,
                    MetadataApplier applier) {

                Metadata headers = new Metadata();

                Metadata.Key<String> authorizationKey =
                        Metadata.Key.of(
                                "authorization",
                                Metadata.ASCII_STRING_MARSHALLER
                        );

                headers.put(authorizationKey, "Bearer " + token);

                applier.apply(headers);
            }
        };
    }

    @BeforeAll
    static void setUp() {

        channel = ManagedChannelBuilder
                .forAddress("localhost", 9092)
                .usePlaintext()
                .build();

        blockingStub = AgentServiceGrpc
                .newBlockingStub(channel)
                .withCallCredentials(testCredentials(TEST_TOKEN));

        unauthenticatedStub =
                AgentServiceGrpc.newBlockingStub(channel);
    }

    @AfterAll
    static void tearDown() {
        if (channel != null) {
            channel.shutdownNow();
        }
    }

    @Test
    void shouldRegisterAgentThroughGrpc() {

        String agentId = "GRPC_TEST_" + UUID.randomUUID();

        AgentRegistrationRequest request =
                AgentRegistrationRequest.newBuilder()
                        .setAgentId(agentId)
                        .setAgentName("GrpcTestAgent")
                        .setEndpoint("http://localhost:9001")
                        .build();

        AgentRegistrationResponse response =
                blockingStub.registerAgent(request);

        assertTrue(response.getSuccess());
        assertEquals(agentId, response.getAgentId());
        assertNotNull(agentRepository.findById(agentId));
    }

    @Test
    void shouldRejectDuplicateAgentRegistration() {

        String agentId = "GRPC_DUPLICATE_" + UUID.randomUUID();
        AgentRegistrationRequest request =
                AgentRegistrationRequest.newBuilder()
                        .setAgentId(agentId)
                        .setAgentName("DuplicateTestAgent")
                        .setEndpoint("http://localhost:9002")
                        .build();

        blockingStub.registerAgent(request);

        StatusRuntimeException exception =
                assertThrows(
                        StatusRuntimeException.class,
                        () -> blockingStub.registerAgent(request)
                );

        assertEquals(
                Status.Code.ALREADY_EXISTS,
                exception.getStatus().getCode()
        );
    }

    @Test
    void shouldRejectRegistrationWithMissingFields() {

        AgentRegistrationRequest request =
                AgentRegistrationRequest.newBuilder()
                        .setAgentId("")
                        .setAgentName("InvalidAgent")
                        .setEndpoint("http://localhost:9003")
                        .build();

        StatusRuntimeException exception =
                assertThrows(
                        StatusRuntimeException.class,
                        () -> blockingStub.registerAgent(request)
                );

        assertEquals(
                Status.Code.INVALID_ARGUMENT,
                exception.getStatus().getCode()
        );
    }

    @Test
    void shouldRejectUnauthenticatedGrpcRequest() {

        AgentRegistrationRequest request =
                AgentRegistrationRequest.newBuilder()
                        .setAgentId("GRPC_UNAUTHORIZED_001")
                        .setAgentName("UnauthorizedAgent")
                        .setEndpoint("http://localhost:9004")
                        .build();

        StatusRuntimeException exception =
                assertThrows(
                        StatusRuntimeException.class,
                        () -> unauthenticatedStub.registerAgent(request)
                );

        assertEquals(
                Status.Code.UNAUTHENTICATED,
                exception.getStatus().getCode()
        );

        assertNull(
                agentRepository.findById("GRPC_UNAUTHORIZED_001")
        );
    }

    @Test
    void shouldRejectInvalidGrpcToken() {

        AgentServiceGrpc.AgentServiceBlockingStub invalidStub =
                AgentServiceGrpc.newBlockingStub(channel)
                        .withCallCredentials(
                                testCredentials("incorrect-token")
                        );

        AgentRegistrationRequest request =
                AgentRegistrationRequest.newBuilder()
                        .setAgentId("GRPC_INVALID_TOKEN_001")
                        .setAgentName("InvalidTokenAgent")
                        .setEndpoint("http://localhost:9005")
                        .build();

        StatusRuntimeException exception =
                assertThrows(
                        StatusRuntimeException.class,
                        () -> invalidStub.registerAgent(request)
                );

        assertEquals(
                Status.Code.UNAUTHENTICATED,
                exception.getStatus().getCode()
        );

        assertNull(
                agentRepository.findById("GRPC_INVALID_TOKEN_001")
        );
    }
}
