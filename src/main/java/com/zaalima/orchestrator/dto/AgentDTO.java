
package com.zaalima.orchestrator.dto;

public class AgentDTO {

    private String agentId;
    private String agentName;
    private String endpoint;

    // Default constructor
    public AgentDTO() {
    }

    // Parameterized constructor
    public AgentDTO(String agentId, String agentName,
                    String endpoint) {
        this.agentId = agentId;
        this.agentName = agentName;
        this.endpoint = endpoint;
    }

    // Getters
    public String getAgentId() {
        return agentId;
    }

    public String getAgentName() {
        return agentName;
    }

    public String getEndpoint() {
        return endpoint;
    }

    // Setters
    public void setAgentId(String agentId) {
        this.agentId = agentId;
    }

    public void setAgentName(String agentName) {
        this.agentName = agentName;
    }

    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }
}
