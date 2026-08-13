package com.learnkafka.broker;

import com.learnkafka.cluster.BrokerNode;
import com.learnkafka.cluster.ClusterMetadata;
import com.learnkafka.cluster.Controller;
import com.learnkafka.model.*;
import com.learnkafka.net.client.KafkaNettyClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Follower 后台任务：定时向 Leader 发送 FetchRequest 拉取日志，执行副本同步
 */
public class FollowerSyncTask {
    private static final Logger log = LoggerFactory.getLogger(FollowerSyncTask.class);

    private static final long SYNC_INTERVAL_MS = 500; // 同步间隔 500ms
    private static final int MAX_FETCH_BYTES = 1024 * 1024; // 每次最大拉取 1MB

    private final int brokerId;
    private final TopicManager topicManager;
    private final ClusterMetadata metadata;
    private final KafkaNettyClient client;
    private final Controller controller;
    private final ScheduledExecutorService scheduler;
    private volatile boolean running = true;

    public FollowerSyncTask(int brokerId, TopicManager topicManager, ClusterMetadata metadata,
                            KafkaNettyClient client, Controller controller) {
        this.brokerId = brokerId;
        this.topicManager = topicManager;
        this.metadata = metadata;
        this.client = client;
        this.controller = controller;
        this.scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "follower-sync-" + brokerId);
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * 启动 Follower 同步任务
     */
    public void start() {
        scheduler.scheduleWithFixedDelay(this::syncAllPartitions, SYNC_INTERVAL_MS, SYNC_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("Broker-{}: FollowerSyncTask started", brokerId);
    }

    /**
     * 同步所有 Follower 分区
     */
    private void syncAllPartitions() {
        if (!running) return;
        try {
            for (var entry : topicManager.getAllPartitions().entrySet()) {
                String tp = entry.getKey();
                Partition partition = entry.getValue();

                // 解析 topic 和 partition
                int dashIdx = tp.lastIndexOf('-');
                String topic = tp.substring(0, dashIdx);
                int partitionId = Integer.parseInt(tp.substring(dashIdx + 1));

                // 检查本 broker 是否是 follower
                int leaderId = metadata.getLeader(tp);
                if (leaderId == brokerId) continue; // 自己是 leader，跳过
                if (leaderId < 0) continue;

                BrokerNode leaderNode = metadata.getBroker(leaderId);
                if (leaderNode == null || !leaderNode.isAlive()) continue;

                try {
                    syncPartition(leaderNode, topic, partitionId, partition);
                } catch (Exception e) {
                    log.debug("Broker-{}: sync failed for {} from broker-{}: {}",
                            brokerId, tp, leaderId, e.getMessage());
                }
            }
        } catch (Exception e) {
            log.error("Broker-{}: FollowerSyncTask error", brokerId, e);
        }
    }

    /**
     * 同步单个分区
     */
    private void syncPartition(BrokerNode leaderNode, String topic, int partitionId, Partition partition) throws Exception {
        long fetchOffset = partition.getLogEndOffset();

        FetchRequest req = new FetchRequest(topic, partitionId, fetchOffset, MAX_FETCH_BYTES, brokerId);
        byte[] reqBytes = req.toBytes();

        byte[] respBytes = client.sendSync(leaderNode.getHost(), leaderNode.getPort(),
                RpcCode.FETCH, reqBytes, 5000);

        FetchResponse resp = FetchResponse.fromBytes(respBytes);
        if (!resp.isSuccess() || resp.getRecords().isEmpty()) return;

        List<MessageRecord> records = resp.getRecords();
        partition.appendRecords(records);
        partition.setHighWatermark(resp.getHighWatermark());

        // 更新 Controller 中 follower 的同步状态
        String tp = topic + "-" + partitionId;
        long newLeo = partition.getLogEndOffset();

        if (controller != null) {
            controller.updateFollowerSync(tp, brokerId, newLeo);
            long hw = controller.advanceHighWatermark(tp);
            partition.setHighWatermark(hw);

            // 更新 Replica 对象的 LEO
            var replicas = controller.getIsrManager().getAllReplicas().get(tp);
            if (replicas != null) {
                for (var r : replicas) {
                    if (r.getBrokerId() == brokerId) {
                        r.setLogEndOffset(newLeo);
                    }
                }
            }
        }

        log.debug("Broker-{}: synced {} records for {}, new LEO={}", brokerId, records.size(), tp, newLeo);
    }

    public void stop() {
        running = false;
        scheduler.shutdown();
        try {
            scheduler.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Broker-{}: FollowerSyncTask stopped", brokerId);
    }
}
