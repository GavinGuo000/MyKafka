package com.learnkafka.broker;

import com.learnkafka.cluster.Replica;
import com.learnkafka.model.MessageRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 分区逻辑对象：读写只走 Leader 副本
 * appendRecords：写入消息到 Leader 本地副本，更新 LEO，等待 ISR 推进 HW
 * fetchRecords：根据 offset 读取消息，不能超过高水位 HW
 */
public class Partition {
    private static final Logger log = LoggerFactory.getLogger(Partition.class);

    private final String topic;
    private final int partitionId;
    private final LocalReplica localReplica;
    private volatile long highWatermark = 0;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    public Partition(String topic, int partitionId, LocalReplica localReplica) {
        this.topic = topic;
        this.partitionId = partitionId;
        this.localReplica = localReplica;
    }

    /**
     * 写入消息（仅 Leader 可写）
     * @return 写入的起始 offset
     */
    public long appendRecords(List<MessageRecord> records) throws IOException {
        lock.writeLock().lock();
        try {
            long baseOffset = localReplica.appendRecords(records);
            return baseOffset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 读取消息，不超过 HW
     */
    public List<MessageRecord> fetchRecords(long startOffset, int maxMessages, int maxBytes) throws IOException {
        lock.readLock().lock();
        try {
            return localReplica.fetchRecords(startOffset, maxMessages, maxBytes, highWatermark);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * 获取本地 LEO
     */
    public long getLogEndOffset() {
        return localReplica.getLogEndOffset();
    }

    /**
     * 获取当前 HW
     */
    public long getHighWatermark() {
        return highWatermark;
    }

    /**
     * 更新 HW（由 Controller/IsrManager 推进后同步到本地）
     */
    public void setHighWatermark(long hw) {
        if (hw > this.highWatermark) {
            this.highWatermark = hw;
        }
    }

    public String getTopic() { return topic; }
    public int getPartitionId() { return partitionId; }
    public LocalReplica getLocalReplica() { return localReplica; }

    public String getTopicPartition() {
        return topic + "-" + partitionId;
    }

    public void close() throws IOException {
        localReplica.close();
    }
}
