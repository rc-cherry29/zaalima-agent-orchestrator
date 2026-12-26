
package com.zaalima.orchestrator;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
        "app.security.api-token=Zaalima-Test-Token",
        "app.redis.listener.enabled=false",
        "spring.grpc.server.port=0"
})
class ZaalimaAgentOrchestratorApplicationTests {

    @Test
    void contextLoads() {
    }
}
