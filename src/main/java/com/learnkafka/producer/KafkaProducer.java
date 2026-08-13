package com.learnkafka.producer;

import com.learnkafka.cluster.BrokerNode;
import com.learnkafka.cluster.ClusterMetadata;
import com.learnkafka.model.*;
import com.learnkafka.net.client.KafkaNettyClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 生产者：寻址 Partition-Leader，发送 ProduceRequest，等待 ISR 应答
 */
public class KafkaProducer {
    private static final Logger log = LoggerFactory.getLogger(KafkaProducer.class);

    private final ClusterMetadata metadata;
    private final KafkaNettyClient client;
    private final int acks;          // -1 表示等待全部 ISR 确认
    private final int retries;       // 失败重试次数

    public KafkaProducer(ClusterMetadata metadata, KafkaNettyClient client) {
        this(metadata, client, -1, 3);
    }

    public KafkaProducer(ClusterMetadata metadata, KafkaNettyClient client, int acks, int retries) {
        this.metadata = metadata;
        this.client = client;
        this.acks = acks;
        this.retries = retries;
    }

    /**
     * 发送消息到指定 topic
     * @param topic 主题
     * @param key 消息 key
     * @param value 消息 value
     * @return 写入的起始 offset
     */
    public long send(String topic, String key, String value) throws Exception {
        // 简单分区策略：随机选一个分区
        Map<Integer, ?> partitions = metadata.getTopicPartitions(topic);
        if (partitions == null || partitions.isEmpty()) {
            throw new IllegalStateException("Topic " + topic + " not found");
        }
        int partitionId = ThreadLocalRandom.current().nextInt(partitions.size());

        return send(topic, partitionId, key, value);
    }

    /**
     * 发送消息到指定 topic-partition
     */
    public long send(String topic, int partition, String key, String value) throws Exception {
        // 查找 Leader
        BrokerNode leader = metadata.getLeaderBroker(topic, partition);
        if (leader == null || !leader.isAlive()) {
            throw new IOException("No leader for " + topic + "-" + partition);
        }

        List<MessageRecord> records = new ArrayList<>();
        records.add(MessageRecord.of(0, key, value));

        ProduceRequest req = new ProduceRequest(topic, partition, records, acks);
        byte[] reqBytes = req.toBytes();

        Exception lastException = null;
        for (int attempt = 0; attempt <= retries; attempt++) {
            try {
                // 重新获取 leader（可能已经切换）
                leader = metadata.getLeaderBroker(topic, partition);
                if (leader == null || !leader.isAlive()) {
                    Thread.sleep(500);
                    continue;
                }

                byte[] respBytes = client.sendSync(leader.getHost(), leader.getPort(),
                        RpcCode.PRODUCE, reqBytes, 10000);

                ProduceResponse resp = ProduceResponse.fromBytes(respBytes);
                if (resp.isSuccess()) {
                    log.debug("Produced to {}-{} offset={}", topic, partition, resp.getBaseOffset());
                    return resp.getBaseOffset();
                } else {
                    lastException = new IOException("Produce failed: " + resp.getError());
                }
            } catch (Exception e) {
                lastException = e;
                log.warn("Produce attempt {} failed: {}", attempt, e.getMessage());
                Thread.sleep(500);
            }
        }

        throw lastException != null ? lastException : new IOException("Produce failed after retries");
    }

    /**
     * 批量发送消息
     */
    public long sendBatch(String topic, int partition, List<MessageRecord> records) throws Exception {
        BrokerNode leader = metadata.getLeaderBroker(topic, partition);
        if (leader == null || !leader.isAlive()) {
            throw new IOException("No leader for " + topic + "-" + partition);
        }

        ProduceRequest req = new ProduceRequest(topic, partition, records, acks);
        byte[] reqBytes = req.toBytes();

        byte[] respBytes = client.sendSync(leader.getHost(), leader.getPort(),
                RpcCode.PRODUCE, reqBytes, 10000);

        ProduceResponse resp = ProduceResponse.fromBytes(respBytes);
        if (resp.isSuccess()) {
            return resp.getBaseOffset();
        }
        throw new IOException("Batch produce failed: " + resp.getError());
    }
}
