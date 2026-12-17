
package com.zaalima.orchestrator.config;

import com.zaalima.orchestrator.messaging.AgentEventSubscriber;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

@Configuration
public class RedisConfig {

    @Bean
    public ChannelTopic agentEventsTopic() {
        return new ChannelTopic("agent-events");
    }

    @Bean
    @ConditionalOnProperty(
            prefix = "app.redis.listener",
            name = "enabled",
            havingValue = "true",
            matchIfMissing = true
    )
    public RedisMessageListenerContainer redisMessageListenerContainer(
            RedisConnectionFactory connectionFactory,
            AgentEventSubscriber subscriber,
            ChannelTopic agentEventsTopic) {

        RedisMessageListenerContainer container =
                new RedisMessageListenerContainer();

        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(subscriber, agentEventsTopic);

        return container;
    }
}
