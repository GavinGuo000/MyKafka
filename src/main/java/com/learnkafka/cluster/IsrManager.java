package com.learnkafka.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ISR 集合维护：判断副本是否同步
 * Follower 副本同步落后超过阈值，则移出 ISR；追上后重新加入 ISR
 */
public class IsrManager {
    private static final Logger log = LoggerFactory.getLogger(IsrManager.class);

    private static final long DEFAULT_REPLICA_LAG_THRESHOLD_MS = 10_000; // 10秒同步延迟阈值

    private final long replicaLagThresholdMs;
    // topicPartition -> ISR 集合（brokerId 列表）
    private final ConcurrentHashMap<String, Set<Integer>> isrMap = new ConcurrentHashMap<>();
    // topicPartition -> 所有副本的 brokerId
    private final ConcurrentHashMap<String, List<Replica>> replicaMap = new ConcurrentHashMap<>();

    public IsrManager() {
        this(DEFAULT_REPLICA_LAG_THRESHOLD_MS);
    }

    public IsrManager(long replicaLagThresholdMs) {
        this.replicaLagThresholdMs = replicaLagThresholdMs;
    }

    /**
     * 注册分区副本
     */
    public void registerPartition(String topicPartition, List<Replica> replicas) {
        Set<Integer> isr = new HashSet<>();
        for (Replica r : replicas) {
            isr.add(r.getBrokerId());
        }
        isrMap.put(topicPartition, Collections.synchronizedSet(isr));
        replicaMap.put(topicPartition, replicas);
    }

    /**
     * 获取 ISR 集合
     */
    public Set<Integer> getIsr(String topicPartition) {
        return isrMap.getOrDefault(topicPartition, Collections.emptySet());
    }

    /**
     * 更新 follower 的 LEO，检查是否应加入或移出 ISR
     */
    public void updateFollowerSyncStatus(String topicPartition, int followerBrokerId, long followerLeo) {
        List<Replica> replicas = replicaMap.get(topicPartition);
        if (replicas == null) return;

        Replica followerReplica = null;
        Replica leaderReplica = null;

        for (Replica r : replicas) {
            if (r.getBrokerId() == followerBrokerId) {
                followerReplica = r;
            }
            if (r.getRole() == Replica.Role.LEADER) {
                leaderReplica = r;
            }
        }

        if (followerReplica == null || leaderReplica == null) return;

        Set<Integer> isr = isrMap.get(topicPartition);
        if (isr == null) return;

        // 判断 follower 是否追上 leader
        long lag = leaderReplica.getLogEndOffset() - followerLeo;
        long timeLag = System.currentTimeMillis() - followerReplica.getLastSyncTime();

        if (lag <= 1 || timeLag < replicaLagThresholdMs) {
            // 追上，加入 ISR
            if (isr.add(followerBrokerId)) {
                log.info("Replica {} joined ISR for {}", followerBrokerId, topicPartition);
            }
        } else {
            // 落后太多，移出 ISR
            if (isr.remove(followerBrokerId)) {
                log.warn("Replica {} removed from ISR for {} (lag={}, timeLag={}ms)",
                        followerBrokerId, topicPartition, lag, timeLag);
            }
        }
    }

    /**
     * 推进高水位：HW = min(ISR 中所有副本的 LEO)
     */
    public long advanceHighWatermark(String topicPartition) {
        List<Replica> replicas = replicaMap.get(topicPartition);
        if (replicas == null) return 0;

        Set<Integer> isr = isrMap.get(topicPartition);
        if (isr == null || isr.isEmpty()) return 0;

        long minLeo = Long.MAX_VALUE;
        for (Replica r : replicas) {
            if (isr.contains(r.getBrokerId())) {
                minLeo = Math.min(minLeo, r.getLogEndOffset());
            }
        }

        // 更新所有副本的 HW
        for (Replica r : replicas) {
            if (minLeo > r.getHighWatermark()) {
                r.setHighWatermark(minLeo);
            }
        }

        return minLeo;
    }

    /**
     * 从 ISR 中选举新 Leader
     */
    public int electLeader(String topicPartition, Set<Integer> aliveBrokers) {
        Set<Integer> isr = isrMap.get(topicPartition);
        if (isr == null || isr.isEmpty()) return -1;

        // 优先从 ISR 中选择存活的 broker
        for (int brokerId : isr) {
            if (aliveBrokers.contains(brokerId)) {
                return brokerId;
            }
        }
        return -1;
    }

    /**
     * 节点下线时，将相关分区的该节点从 ISR 移除
     */
    public void removeBroker(int brokerId) {
        for (Map.Entry<String, Set<Integer>> entry : isrMap.entrySet()) {
            entry.getValue().remove(brokerId);
        }
    }

    /**
     * 检查 ISR 是否全部同步完成（用于 acks=-1）
     */
    public boolean isAllIsrSynced(String topicPartition, long targetOffset) {
        List<Replica> replicas = replicaMap.get(topicPartition);
        if (replicas == null) return false;

        Set<Integer> isr = isrMap.get(topicPartition);
        if (isr == null) return false;

        for (Replica r : replicas) {
            if (isr.contains(r.getBrokerId())) {
                if (r.getLogEndOffset() < targetOffset) {
                    return false;
                }
            }
        }
        return true;
    }

    public Map<String, Set<Integer>> getAllIsr() {
        return Collections.unmodifiableMap(isrMap);
    }

    public Map<String, List<Replica>> getAllReplicas() {
        return Collections.unmodifiableMap(replicaMap);
    }
}
