package com.learnkafka.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 消费者组协调器：offset 持久化管理
 * offset 存储在内部系统 Topic __consumer_offsets，持久化到日志文件
 * 简化实现：组内分区分配、rebalance
 */
public class GroupCoordinator {
    private static final Logger log = LoggerFactory.getLogger(GroupCoordinator.class);

    // groupId -> (topicPartition -> committedOffset)
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> committedOffsets = new ConcurrentHashMap<>();
    // groupId -> 组成员 consumerId 列表
    private final ConcurrentHashMap<String, List<String>> groupMembers = new ConcurrentHashMap<>();
    // groupId -> (consumerId -> 分配的 topicPartitions)
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, List<String>>> assignments = new ConcurrentHashMap<>();

    private final File offsetStoreDir;

    public GroupCoordinator(File logDir) {
        this.offsetStoreDir = new File(logDir, "__consumer_offsets");
        if (!offsetStoreDir.exists()) offsetStoreDir.mkdirs();
        loadOffsets();
    }

    /**
     * 加入消费者组
     * @return 分配给该 consumer 的分区列表
     */
    public synchronized List<String> joinGroup(String groupId, String consumerId, List<String> topicPartitions) {
        groupMembers.computeIfAbsent(groupId, k -> new ArrayList<>());
        List<String> members = groupMembers.get(groupId);

        if (!members.contains(consumerId)) {
            members.add(consumerId);
            log.info("Consumer {} joined group {}", consumerId, groupId);
        }

        // 简单轮询分区分配
        rebalance(groupId, topicPartitions);

        ConcurrentHashMap<String, List<String>> groupAssignments = assignments.get(groupId);
        if (groupAssignments != null) {
            return groupAssignments.getOrDefault(consumerId, Collections.emptyList());
        }
        return Collections.emptyList();
    }

    /**
     * 简单的分区分配（round-robin）
     */
    private void rebalance(String groupId, List<String> topicPartitions) {
        List<String> members = groupMembers.get(groupId);
        if (members == null || members.isEmpty()) return;

        ConcurrentHashMap<String, List<String>> groupAssignments = new ConcurrentHashMap<>();
        for (String m : members) {
            groupAssignments.put(m, new ArrayList<>());
        }

        for (int i = 0; i < topicPartitions.size(); i++) {
            String member = members.get(i % members.size());
            groupAssignments.get(member).add(topicPartitions.get(i));
        }

        assignments.put(groupId, groupAssignments);
        log.info("Group {} rebalanced: {} members, {} partitions", groupId, members.size(), topicPartitions.size());
    }

    /**
     * 提交 offset
     */
    public void commitOffset(String groupId, String topicPartition, long offset) {
        committedOffsets.computeIfAbsent(groupId, k -> new ConcurrentHashMap<>())
                .put(topicPartition, offset);
        persistOffsets();
        log.debug("Committed offset for group={}, tp={}, offset={}", groupId, topicPartition, offset);
    }

    /**
     * 获取已提交的 offset
     */
    public long getCommittedOffset(String groupId, String topicPartition) {
        ConcurrentHashMap<String, Long> groupOffsets = committedOffsets.get(groupId);
        if (groupOffsets == null) return 0;
        return groupOffsets.getOrDefault(topicPartition, 0L);
    }

    /**
     * 持久化 offset 到文件
     */
    private void persistOffsets() {
        File file = new File(offsetStoreDir, "offsets.dat");
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(file))) {
            oos.writeObject(new HashMap<>(committedOffsets));
        } catch (IOException e) {
            log.error("Failed to persist offsets", e);
        }
    }

    /**
     * 加载 offset
     */
    @SuppressWarnings("unchecked")
    private void loadOffsets() {
        File file = new File(offsetStoreDir, "offsets.dat");
        if (!file.exists()) return;
        try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
            Map<String, ConcurrentHashMap<String, Long>> loaded =
                    (Map<String, ConcurrentHashMap<String, Long>>) ois.readObject();
            committedOffsets.putAll(loaded);
            log.info("Loaded persisted offsets for {} groups", loaded.size());
        } catch (Exception e) {
            log.warn("Failed to load offsets, starting fresh", e);
        }
    }
}
