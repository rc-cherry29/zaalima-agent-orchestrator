
package com.zaalima.orchestrator.grpc;

import com.zaalima.orchestrator.dto.AgentDTO;
import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.exception.AgentAlreadyExistsException;
import com.zaalima.orchestrator.service.AgentService;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import org.springframework.grpc.server.service.GrpcService;

@GrpcService
public class AgentGrpcService extends AgentServiceGrpc.AgentServiceImplBase {

    private final AgentService agentService;

    public AgentGrpcService(AgentService agentService) {
        this.agentService = agentService;
    }

    @Override
    public void registerAgent(
            AgentRegistrationRequest request,
            StreamObserver<AgentRegistrationResponse> responseObserver) {

        try {
            // Validate incoming request
            if (request.getAgentId().isBlank()
                    || request.getAgentName().isBlank()
                    || request.getEndpoint().isBlank()) {

                throw Status.INVALID_ARGUMENT
                        .withDescription("Agent ID, name and endpoint are required")
                        .asRuntimeException();
            }

            // Convert gRPC request into AgentDTO
            AgentDTO agentDTO = new AgentDTO();
            agentDTO.setAgentId(request.getAgentId());
            agentDTO.setAgentName(request.getAgentName());
            agentDTO.setEndpoint(request.getEndpoint());

            // Register agent through existing service
            Agent agent = agentService.registerAgent(agentDTO);

            AgentRegistrationResponse response =
                    AgentRegistrationResponse.newBuilder()
                            .setAgentId(agent.getAgentId())
                            .setMessage("Agent registered successfully")
                            .setSuccess(true)
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (AgentAlreadyExistsException exception) {

            responseObserver.onError(
                    Status.ALREADY_EXISTS
                            .withDescription(exception.getMessage())
                            .asRuntimeException()
            );

        } catch (io.grpc.StatusRuntimeException exception) {

            responseObserver.onError(exception);

        } catch (Exception exception) {

            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("Agent registration failed")
                            .asRuntimeException()
            );
        }
    }
}
