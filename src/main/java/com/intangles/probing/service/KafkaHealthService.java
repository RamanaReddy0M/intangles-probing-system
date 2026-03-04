package com.intangles.probing.service;

import com.intangles.probing.kafka.KafkaTopicConfig;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
public class KafkaHealthService {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private final AdminClient adminClient;

    public Map<String, Object> getHealth() {
        Map<String, Object> health = new HashMap<>();
        try {
            ListTopicsResult result = adminClient.listTopics();
            Set<String> topicNames = result.names().get(5, TimeUnit.SECONDS);
            health.put("kafkaConnected", true);
            health.put("bootstrapServers", bootstrapServers);
            health.put("topics", topicNames);
        } catch (Exception e) {
            health.put("kafkaConnected", false);
            health.put("bootstrapServers", bootstrapServers);
            health.put("error", e.getMessage());
            health.put("topics", Set.of());
        }
        return health;
    }
}

