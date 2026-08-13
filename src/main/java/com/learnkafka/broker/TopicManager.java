package com.learnkafka.broker;

import com.learnkafka.cluster.Controller;
import com.learnkafka.cluster.Replica;
import com.learnkafka.storage.FlushPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Topic 管理：创建分区与副本分配
 */
public class TopicManager {
    private static final Logger log = LoggerFactory.getLogger(TopicManager.class);

    private final int brokerId;
    private final File logDir;
    private final FlushPolicy flushPolicy;
    // topicPartition -> Partition（仅包含本 Broker 拥有的分区）
    private final ConcurrentHashMap<String, Partition> partitions = new ConcurrentHashMap<>();

    public TopicManager(int brokerId, File logDir, FlushPolicy flushPolicy) {
        this.brokerId = brokerId;
        this.logDir = logDir;
        this.flushPolicy = flushPolicy;
    }

    /**
     * 根据 Controller 分配的副本信息，初始化本地 Partition
     */
    public void initPartitionsFromMetadata(String topic, Map<Integer, List<Replica>> topicPartitions) throws IOException {
        for (Map.Entry<Integer, List<Replica>> entry : topicPartitions.entrySet()) {
            int partitionId = entry.getKey();
            List<Replica> replicas = entry.getValue();

            // 检查当前 broker 是否拥有此分区的副本
            for (Replica replica : replicas) {
                if (replica.getBrokerId() == brokerId) {
                    String tp = topic + "-" + partitionId;
                    if (!partitions.containsKey(tp)) {
                        LocalReplica localReplica = new LocalReplica(topic, partitionId, logDir, flushPolicy);
                        Partition partition = new Partition(topic, partitionId, localReplica);
                        partitions.put(tp, partition);
                        log.info("Broker-{}: initialized local partition {}", brokerId, tp);
                    }
                    break;
                }
            }
        }
    }

    /**
     * 获取分区
     */
    public Partition getPartition(String topic, int partitionId) {
        return partitions.get(topic + "-" + partitionId);
    }

    /**
     * 获取所有分区
     */
    public Map<String, Partition> getAllPartitions() {
        return Collections.unmodifiableMap(partitions);
    }

    /**
     * 关闭所有分区
     */
    public void close() throws IOException {
        for (Partition p : partitions.values()) {
            p.close();
        }
    }
}
