package com.learnkafka.consumer;

import com.learnkafka.cluster.BrokerNode;
import com.learnkafka.cluster.ClusterMetadata;
import com.learnkafka.model.*;
import com.learnkafka.net.client.KafkaNettyClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;

/**
 * 消费者：加入组、分配分区、拉取消息、提交 offset
 */
public class KafkaConsumer {
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumer.class);

    private final String consumerId;
    private final String groupId;
    private final ClusterMetadata metadata;
    private final KafkaNettyClient client;
    private final GroupCoordinator coordinator;
    private final String topic;

    // 分配的分区
    private List<String> assignedPartitions = new ArrayList<>();
    // 本地消费位点 (topicPartition -> nextOffset)
    private final Map<String, Long> localOffsets = new HashMap<>();

    public KafkaConsumer(String consumerId, String groupId, String topic,
                         ClusterMetadata metadata, KafkaNettyClient client,
                         GroupCoordinator coordinator) {
        this.consumerId = consumerId;
        this.groupId = groupId;
        this.topic = topic;
        this.metadata = metadata;
        this.client = client;
        this.coordinator = coordinator;
    }

    /**
     * 加入消费者组
     */
    public void join() {
        // 获取 topic 的所有分区
        List<String> topicPartitions = new ArrayList<>();
        Map<Integer, ?> partitions = metadata.getTopicPartitions(topic);
        if (partitions != null) {
            for (int p : partitions.keySet()) {
                topicPartitions.add(topic + "-" + p);
            }
        }
        Collections.sort(topicPartitions);

        assignedPartitions = coordinator.joinGroup(groupId, consumerId, topicPartitions);

        // 恢复已提交的 offset
        for (String tp : assignedPartitions) {
            long committed = coordinator.getCommittedOffset(groupId, tp);
            localOffsets.put(tp, committed);
        }

        log.info("Consumer {} joined group {}, assigned partitions: {}", consumerId, groupId, assignedPartitions);
    }

    /**
     * 拉取消息
     * @return 消息列表（可能为空）
     */
    public List<MessageRecord> poll() throws Exception {
        List<MessageRecord> allRecords = new ArrayList<>();

        for (String tp : assignedPartitions) {
            int dashIdx = tp.lastIndexOf('-');
            String topicName = tp.substring(0, dashIdx);
            int partitionId = Integer.parseInt(tp.substring(dashIdx + 1));

            BrokerNode leader = metadata.getLeaderBroker(topicName, partitionId);
            if (leader == null || !leader.isAlive()) {
                log.debug("No leader for {}, skipping", tp);
                continue;
            }

            long fetchOffset = localOffsets.getOrDefault(tp, 0L);

            FetchRequest req = new FetchRequest(topicName, partitionId, fetchOffset, 1024 * 1024, -1);
            byte[] reqBytes = req.toBytes();

            try {
                byte[] respBytes = client.sendSync(leader.getHost(), leader.getPort(),
                        RpcCode.FETCH, reqBytes, 5000);

                FetchResponse resp = FetchResponse.fromBytes(respBytes);
                if (resp.isSuccess() && !resp.getRecords().isEmpty()) {
                    allRecords.addAll(resp.getRecords());
                    // 更新本地 offset
                    long maxOffset = resp.getRecords().get(resp.getRecords().size() - 1).getLogOffset() + 1;
                    localOffsets.put(tp, maxOffset);
                }
            } catch (Exception e) {
                log.debug("Fetch failed for {}: {}", tp, e.getMessage());
            }
        }

        return allRecords;
    }

    /**
     * 提交 offset
     */
    public void commitOffsets() {
        for (var entry : localOffsets.entrySet()) {
            coordinator.commitOffset(groupId, entry.getKey(), entry.getValue());
        }
    }

    /**
     * 提交指定分区的 offset
     */
    public void commitOffset(String topicPartition, long offset) {
        localOffsets.put(topicPartition, offset);
        coordinator.commitOffset(groupId, topicPartition, offset);
    }

    public String getConsumerId() { return consumerId; }
    public String getGroupId() { return groupId; }
    public List<String> getAssignedPartitions() { return assignedPartitions; }
}
