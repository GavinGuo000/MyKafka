package com.learnkafka.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * 集群控制器：元数据、Leader 分配、ISR 维护
 * 集群单点控制器，维护全集群元数据
 */
public class Controller {
    private static final Logger log = LoggerFactory.getLogger(Controller.class);

    private final int controllerBrokerId;
    private final ClusterMetadata metadata;
    private final IsrManager isrManager;

    public Controller(int controllerBrokerId, ClusterMetadata metadata, IsrManager isrManager) {
        this.controllerBrokerId = controllerBrokerId;
        this.metadata = metadata;
        this.isrManager = isrManager;
        this.metadata.setControllerId(controllerBrokerId);
    }

    /**
     * 注册 Broker 节点
     */
    public void registerBroker(BrokerNode node) {
        metadata.addBroker(node);
        log.info("Controller: registered broker {}", node);
    }

    /**
     * 创建 Topic：执行副本分配到不同 Broker
     */
    public void createTopic(String topic, int partitionNum, int replicationFactor) {
        List<BrokerNode> aliveBrokers = new ArrayList<>();
        for (BrokerNode node : metadata.getBrokers().values()) {
            if (node.isAlive()) aliveBrokers.add(node);
        }

        if (aliveBrokers.size() < replicationFactor) {
            throw new IllegalStateException("Not enough brokers for replication factor " + replicationFactor);
        }

        Map<Integer, List<Replica>> partitions = new HashMap<>();
        int brokerIdx = 0;

        for (int p = 0; p < partitionNum; p++) {
            List<Replica> replicas = new ArrayList<>();
            Set<Integer> usedBrokers = new HashSet<>();

            for (int r = 0; r < replicationFactor; r++) {
                // 确保副本分散到不同 Broker
                BrokerNode selected;
                do {
                    selected = aliveBrokers.get(brokerIdx % aliveBrokers.size());
                    brokerIdx++;
                } while (usedBrokers.contains(selected.getBrokerId()));

                usedBrokers.add(selected.getBrokerId());

                Replica.Role role = (r == 0) ? Replica.Role.LEADER : Replica.Role.FOLLOWER;
                Replica replica = new Replica(topic, p, selected.getBrokerId(), role);
                replicas.add(replica);
            }

            partitions.put(p, replicas);

            // 设置 Leader
            String tp = topic + "-" + p;
            metadata.setLeader(tp, replicas.get(0).getBrokerId());

            // 注册 ISR
            isrManager.registerPartition(tp, replicas);
            metadata.setIsr(tp, isrManager.getIsr(tp));

            log.info("Controller: created partition {} with {} replicas, leader=broker-{}",
                    tp, replicationFactor, replicas.get(0).getBrokerId());
        }

        metadata.setTopicPartitions(topic, partitions);
    }

    /**
     * Leader 选举：当 Leader 节点不可用，从 ISR 集合选新 Leader
     */
    public void electNewLeader(String topic, int partition) {
        String tp = topic + "-" + partition;
        int newLeaderId = isrManager.electLeader(tp, metadata.getAliveBrokers());

        if (newLeaderId < 0) {
            log.error("Controller: cannot elect leader for {} - no ISR replica alive", tp);
            return;
        }

        metadata.setLeader(tp, newLeaderId);

        // 更新副本角色
        Map<Integer, List<Replica>> topicParts = metadata.getTopicPartitions(topic);
        if (topicParts != null) {
            List<Replica> replicas = topicParts.get(partition);
            if (replicas != null) {
                for (Replica r : replicas) {
                    if (r.getBrokerId() == newLeaderId) {
                        r.setRole(Replica.Role.LEADER);
                    } else {
                        r.setRole(Replica.Role.FOLLOWER);
                    }
                }
            }
        }

        log.info("Controller: elected broker-{} as new leader for {}", newLeaderId, tp);
    }

    /**
     * 处理 Broker 下线
     */
    public void handleBrokerDown(int brokerId) {
        BrokerNode node = metadata.getBroker(brokerId);
        if (node == null) return;
        node.setAlive(false);
        isrManager.removeBroker(brokerId);

        log.warn("Controller: broker-{} went down, checking affected partitions...", brokerId);

        // 检查该 broker 是否为某些分区的 leader，如果是则重新选举
        for (Map.Entry<String, Map<Integer, List<Replica>>> topicEntry : metadata.getAllTopicPartitions().entrySet()) {
            String topic = topicEntry.getKey();
            for (Map.Entry<Integer, List<Replica>> partEntry : topicEntry.getValue().entrySet()) {
                int partition = partEntry.getKey();
                String tp = topic + "-" + partition;
                int leader = metadata.getLeader(tp);
                if (leader == brokerId) {
                    log.info("Controller: partition {} leader was broker-{}, electing new leader", tp, brokerId);
                    electNewLeader(topic, partition);
                }
            }
        }
    }

    /**
     * 推进 HW 并同步元数据中的 ISR
     */
    public long advanceHighWatermark(String topicPartition) {
        long hw = isrManager.advanceHighWatermark(topicPartition);
        metadata.setIsr(topicPartition, isrManager.getIsr(topicPartition));
        return hw;
    }

    /**
     * 更新 follower 同步状态
     */
    public void updateFollowerSync(String topicPartition, int followerBrokerId, long followerLeo) {
        isrManager.updateFollowerSyncStatus(topicPartition, followerBrokerId, followerLeo);
        metadata.setIsr(topicPartition, isrManager.getIsr(topicPartition));
    }

    public ClusterMetadata getMetadata() { return metadata; }
    public IsrManager getIsrManager() { return isrManager; }
    public int getControllerBrokerId() { return controllerBrokerId; }
}
