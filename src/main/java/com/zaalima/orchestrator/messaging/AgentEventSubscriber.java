
package com.zaalima.orchestrator.messaging;

import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class AgentEventSubscriber implements MessageListener {

    @Override
    public void onMessage(Message message, byte[] pattern) {

        String eventMessage = new String(
                message.getBody(),
                StandardCharsets.UTF_8
        );

        System.out.println("Received Redis event: " + eventMessage);

        // Event processing logic will be added here.
    }
}
