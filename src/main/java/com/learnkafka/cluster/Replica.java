package com.learnkafka.cluster;

import java.io.Serializable;

/**
 * 副本对象：归属 topic-partition，副本所在 brokerId，角色 Leader/Follower
 * 记录副本的 highWatermark(HW) 高水位、logEndOffset(LEO) 日志末端偏移
 */
public class Replica implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Role { LEADER, FOLLOWER }

    private final String topic;
    private final int partition;
    private final int brokerId;    // 副本所在的 Broker
    private volatile Role role;
    private volatile long logEndOffset;    // 本地已写入的最大 offset
    private volatile long highWatermark;   // ISR 全部确认的 offset
    private volatile long lastSyncTime;    // 最后同步时间

    public Replica(String topic, int partition, int brokerId, Role role) {
        this.topic = topic;
        this.partition = partition;
        this.brokerId = brokerId;
        this.role = role;
        this.logEndOffset = 0;
        this.highWatermark = 0;
        this.lastSyncTime = System.currentTimeMillis();
    }

    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public int getBrokerId() { return brokerId; }
    public Role getRole() { return role; }
    public void setRole(Role role) { this.role = role; }
    public long getLogEndOffset() { return logEndOffset; }
    public void setLogEndOffset(long logEndOffset) {
        this.logEndOffset = logEndOffset;
        this.lastSyncTime = System.currentTimeMillis();
    }
    public long getHighWatermark() { return highWatermark; }
    public void setHighWatermark(long highWatermark) { this.highWatermark = highWatermark; }
    public long getLastSyncTime() { return lastSyncTime; }

    /**
     * 获取分区标识 "topic-partition"
     */
    public String getTopicPartition() {
        return topic + "-" + partition;
    }

    @Override
    public String toString() {
        return "Replica{tp=" + getTopicPartition() + ", broker=" + brokerId +
               ", role=" + role + ", LEO=" + logEndOffset + ", HW=" + highWatermark + "}";
    }
}
