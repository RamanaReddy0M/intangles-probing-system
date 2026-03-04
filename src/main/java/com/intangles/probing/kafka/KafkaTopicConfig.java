package com.intangles.probing.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String RAW_EVENTS_TOPIC = "intangles-raw-events";
    /** Single topic for routed events; 2 partitions: even deviceIds → 0, odd → 1 */
    public static final String ROUTED_EVENTS_TOPIC = "intangles-routed-events";
    public static final String REALTIME_EVENTS_TOPIC = "intangles-realtime-events";
    public static final String GOOD_EVENTS_TOPIC = "intangles-good-events";
    public static final String BAD_EVENTS_TOPIC = "intangles-bad-events";

    private static final int ROUTED_PARTITIONS = 2;
    private static final int LANE_PARTITIONS = 2;
    private static final short REPLICATION_FACTOR = 1;

    @Bean
    public NewTopic rawEventsTopic() {
        return TopicBuilder.name(RAW_EVENTS_TOPIC)
                .partitions(1)
                .replicas(REPLICATION_FACTOR)
                .build();
    }

    @Bean
    public NewTopic routedEventsTopic() {
        return TopicBuilder.name(ROUTED_EVENTS_TOPIC)
                .partitions(ROUTED_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .build();
    }

    @Bean
    public NewTopic realtimeEventsTopic() {
        return TopicBuilder.name(REALTIME_EVENTS_TOPIC)
                .partitions(LANE_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .build();
    }

    @Bean
    public NewTopic goodEventsTopic() {
        return TopicBuilder.name(GOOD_EVENTS_TOPIC)
                .partitions(LANE_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .build();
    }

    @Bean
    public NewTopic badEventsTopic() {
        return TopicBuilder.name(BAD_EVENTS_TOPIC)
                .partitions(LANE_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .build();
    }
}
