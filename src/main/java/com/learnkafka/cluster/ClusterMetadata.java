package com.learnkafka.cluster;

import java.io.Serializable;
import java.util.*;

/**
 * 全集群元数据快照：供 Broker、Producer、Consumer 查询元数据
 */
public class ClusterMetadata implements Serializable {
    private static final long serialVersionUID = 1L;

    // brokerId -> BrokerNode
    private final Map<Integer, BrokerNode> brokers = new HashMap<>();
    // topic -> (partition -> List<Replica>) 副本分配
    private final Map<String, Map<Integer, List<Replica>>> topicPartitions = new HashMap<>();
    // topicPartition -> leader brokerId
    private final Map<String, Integer> leaders = new HashMap<>();
    // topicPartition -> ISR brokerIds
    private final Map<String, Set<Integer>> isrMap = new HashMap<>();
    private volatile int controllerId = -1;

    public void addBroker(BrokerNode node) {
        brokers.put(node.getBrokerId(), node);
    }

    public BrokerNode getBroker(int brokerId) {
        return brokers.get(brokerId);
    }

    public Map<Integer, BrokerNode> getBrokers() {
        return Collections.unmodifiableMap(brokers);
    }

    public void setTopicPartitions(String topic, Map<Integer, List<Replica>> partitions) {
        topicPartitions.put(topic, partitions);
    }

    public Map<Integer, List<Replica>> getTopicPartitions(String topic) {
        return topicPartitions.getOrDefault(topic, Collections.emptyMap());
    }

    public Map<String, Map<Integer, List<Replica>>> getAllTopicPartitions() {
        return Collections.unmodifiableMap(topicPartitions);
    }

    public void setLeader(String topicPartition, int leaderBrokerId) {
        leaders.put(topicPartition, leaderBrokerId);
    }

    public int getLeader(String topicPartition) {
        return leaders.getOrDefault(topicPartition, -1);
    }

    /**
     * 根据 topic+partition 查找 Leader 所在 Broker
     */
    public BrokerNode getLeaderBroker(String topic, int partition) {
        String tp = topic + "-" + partition;
        int leaderId = leaders.getOrDefault(tp, -1);
        return leaderId >= 0 ? brokers.get(leaderId) : null;
    }

    public void setIsr(String topicPartition, Set<Integer> isr) {
        isrMap.put(topicPartition, new HashSet<>(isr));
    }

    public Set<Integer> getIsr(String topicPartition) {
        return isrMap.getOrDefault(topicPartition, Collections.emptySet());
    }

    public int getControllerId() { return controllerId; }
    public void setControllerId(int controllerId) { this.controllerId = controllerId; }

    /**
     * 获取所有存活 Broker
     */
    public Set<Integer> getAliveBrokers() {
        Set<Integer> alive = new HashSet<>();
        for (BrokerNode node : brokers.values()) {
            if (node.isAlive()) alive.add(node.getBrokerId());
        }
        return alive;
    }

    @Override
    public String toString() {
        return "ClusterMetadata{brokers=" + brokers.size() +
               ", topics=" + topicPartitions.keySet() +
               ", controller=" + controllerId + "}";
    }
}
