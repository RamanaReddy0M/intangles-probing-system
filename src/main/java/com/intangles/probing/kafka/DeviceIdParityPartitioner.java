package com.intangles.probing.kafka;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

import java.util.List;
import java.util.Map;

/**
 * For the routed topic: partition = deviceId % 2 (odd → 1, even → 0).
 * For other topics: default key-hash partitioning.
 */
public class DeviceIdParityPartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        List<org.apache.kafka.common.PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();

        if (KafkaTopicConfig.ROUTED_EVENTS_TOPIC.equals(topic) && key instanceof Long) {
            long deviceId = (Long) key;
            return (int) (Math.floorMod(deviceId, 2));
        }

        // Default: hash key and take modulo
        if (keyBytes == null) {
            return 0;
        }
        return Utils.toPositive(Utils.murmur2(keyBytes)) % numPartitions;
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}
