
package com.zaalima.orchestrator.entity;

public class Agent {

    private String agentId;
    private String agentName;
    private String status;
    private String endpoint;

    // Constructor
    public Agent(String agentId, String agentName,
                 String status, String endpoint) {
        this.agentId = agentId;
        this.agentName = agentName;
        this.status = status;
        this.endpoint = endpoint;
    }

    // Getters
    public String getAgentId() {
        return agentId;
    }

    public String getAgentName() {
        return agentName;
    }

    public String getStatus() {
        return status;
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

    public void setStatus(String status) {
        this.status = status;
    }

    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }
}
