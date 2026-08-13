package com.learnkafka.broker;

import com.learnkafka.cluster.*;
import com.learnkafka.model.*;
import com.learnkafka.net.client.KafkaNettyClient;
import com.learnkafka.net.server.KafkaNettyServer;
import com.learnkafka.net.server.RequestHandler;
import com.learnkafka.storage.FlushPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.*;

/**
 * Broker 主入口：启动 Netty，加载本地副本
 */
public class KafkaBroker {
    private static final Logger log = LoggerFactory.getLogger(KafkaBroker.class);

    private final int brokerId;
    private final String host;
    private final int port;
    private final File logDir;
    private final FlushPolicy flushPolicy;

    private KafkaNettyServer server;
    private KafkaNettyClient client;
    private TopicManager topicManager;
    private FollowerSyncTask followerSyncTask;
    private Controller controller; // 仅 Controller 节点有

    // 共享的集群元数据（所有 broker 共享同一个引用，由 Controller 维护）
    private ClusterMetadata metadata;
    private IsrManager isrManager;

    public KafkaBroker(int brokerId, String host, int port, String logDir,
                       ClusterMetadata metadata, IsrManager isrManager) {
        this.brokerId = brokerId;
        this.host = host;
        this.port = port;
        this.logDir = new File(logDir);
        this.flushPolicy = new FlushPolicy(100, 500); // 学习版：100条或500ms刷盘
        this.metadata = metadata;
        this.isrManager = isrManager;
    }

    /**
     * 启动 Broker
     */
    public void start() throws Exception {
        // 1. 初始化日志目录
        if (!logDir.exists()) logDir.mkdirs();

        // 2. 初始化 TopicManager
        topicManager = new TopicManager(brokerId, logDir, flushPolicy);

        // 3. 初始化 Netty 客户端
        client = new KafkaNettyClient();
        client.init();

        // 4. 启动 Netty 服务端
        server = new KafkaNettyServer(port, new BrokerRequestHandler());
        server.start();

        log.info("Broker-{} started on {}:{}", brokerId, host, port);
    }

    /**
     * 初始化本地分区（在 createTopic 后调用）
     */
    public void initPartitions(String topic) throws IOException {
        Map<Integer, List<Replica>> topicPartitions = metadata.getTopicPartitions(topic);
        if (topicPartitions != null) {
            topicManager.initPartitionsFromMetadata(topic, topicPartitions);
        }
    }

    /**
     * 启动 Follower 同步任务
     */
    public void startFollowerSync() {
        followerSyncTask = new FollowerSyncTask(brokerId, topicManager, metadata, client, controller);
        followerSyncTask.start();
    }

    /**
     * 设置 Controller（仅 Controller 节点调用）
     */
    public void setController(Controller controller) {
        this.controller = controller;
    }

    /**
     * 停止 Broker
     */
    public void stop() {
        log.info("Stopping Broker-{}...", brokerId);
        if (followerSyncTask != null) followerSyncTask.stop();
        if (server != null) server.stop();
        if (client != null) client.shutdown();
        try {
            if (topicManager != null) topicManager.close();
        } catch (IOException e) {
            log.error("Error closing topic manager", e);
        }
        log.info("Broker-{} stopped", brokerId);
    }

    /**
     * 模拟 Broker 下线
     */
    public void simulateDown() {
        log.warn("Broker-{} simulating shutdown...", brokerId);
        stop();
        BrokerNode node = metadata.getBroker(brokerId);
        if (node != null) node.setAlive(false);
    }

    public int getBrokerId() { return brokerId; }
    public TopicManager getTopicManager() { return topicManager; }
    public ClusterMetadata getMetadata() { return metadata; }
    public KafkaNettyClient getClient() { return client; }

    /**
     * Broker 请求处理器
     */
    private class BrokerRequestHandler implements RequestHandler {
        @Override
        public byte[] handle(RpcCode rpcCode, byte[] payload) throws Exception {
            switch (rpcCode) {
                case PRODUCE:
                    return handleProduce(payload);
                case FETCH:
                    return handleFetch(payload);
                case METADATA:
                    return handleMetadata(payload);
                default:
                    return new byte[]{0}; // unknown
            }
        }

        private byte[] handleProduce(byte[] payload) throws Exception {
            ProduceRequest req = ProduceRequest.fromBytes(payload);
            Partition partition = topicManager.getPartition(req.getTopic(), req.getPartition());

            if (partition == null) {
                return ProduceResponse.fail("Partition not found on this broker").toBytes();
            }

            long baseOffset = partition.appendRecords(req.getRecords());

            // 更新 leader 副本的 LEO
            String tp = req.getTopic() + "-" + req.getPartition();
            var replicas = isrManager.getAllReplicas().get(tp);
            if (replicas != null) {
                for (Replica r : replicas) {
                    if (r.getBrokerId() == brokerId) {
                        r.setLogEndOffset(partition.getLogEndOffset());
                    }
                }
            }

            // 推进 HW
            if (controller != null) {
                long hw = controller.advanceHighWatermark(tp);
                partition.setHighWatermark(hw);
            }

            // 等待 ISR 同步（acks=-1）
            if (req.getAcks() == -1 && controller != null) {
                long targetOffset = partition.getLogEndOffset();
                int retries = 20;
                while (retries-- > 0 && !isrManager.isAllIsrSynced(tp, targetOffset)) {
                    Thread.sleep(100);
                    // 再次推进 HW
                    long hw = controller.advanceHighWatermark(tp);
                    partition.setHighWatermark(hw);
                }
            }

            return ProduceResponse.ok(baseOffset).toBytes();
        }

        private byte[] handleFetch(byte[] payload) throws Exception {
            FetchRequest req = FetchRequest.fromBytes(payload);
            Partition partition = topicManager.getPartition(req.getTopic(), req.getPartition());

            if (partition == null) {
                return FetchResponse.fail("Partition not found").toBytes();
            }

            // 如果是 follower 拉取，返回全部数据（不限于 HW）
            if (req.isFollowerFetch()) {
                List<MessageRecord> records = partition.getLocalReplica()
                        .fetchRecords(req.getFetchOffset(), 1000, req.getMaxBytes(), partition.getLogEndOffset());
                return FetchResponse.ok(partition.getHighWatermark(), records).toBytes();
            }

            // 消费者拉取，不超过 HW
            List<MessageRecord> records = partition.fetchRecords(req.getFetchOffset(), 1000, req.getMaxBytes());
            return FetchResponse.ok(partition.getHighWatermark(), records).toBytes();
        }

        private byte[] handleMetadata(byte[] payload) throws Exception {
            // 返回序列化的元数据信息
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(bos);

            Map<Integer, BrokerNode> brokers = metadata.getBrokers();
            dos.writeInt(brokers.size());
            for (BrokerNode node : brokers.values()) {
                dos.writeInt(node.getBrokerId());
                dos.writeUTF(node.getHost());
                dos.writeInt(node.getPort());
                dos.writeBoolean(node.isAlive());
            }

            // topic 分区 leader 信息
            Map<String, Map<Integer, List<Replica>>> allTopics = metadata.getAllTopicPartitions();
            dos.writeInt(allTopics.size());
            for (var topicEntry : allTopics.entrySet()) {
                dos.writeUTF(topicEntry.getKey());
                Map<Integer, List<Replica>> partitions = topicEntry.getValue();
                dos.writeInt(partitions.size());
                for (var partEntry : partitions.entrySet()) {
                    dos.writeInt(partEntry.getKey());
                    String tp = topicEntry.getKey() + "-" + partEntry.getKey();
                    int leaderId = metadata.getLeader(tp);
                    dos.writeInt(leaderId);
                }
            }

            dos.flush();
            return bos.toByteArray();
        }
    }
}
