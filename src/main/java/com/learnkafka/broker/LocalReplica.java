package com.learnkafka.broker;

import com.learnkafka.model.MessageRecord;
import com.learnkafka.storage.FlushPolicy;
import com.learnkafka.storage.LogManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.List;

/**
 * Broker 本地副本实现：委托 LogManager 做存储读写
 * 写消息：追加到日志段；达到滚动阈值触发新建 LogSegment
 * 读消息：根据 offset，借助 OffsetIndex 定位读取
 */
public class LocalReplica {
    private static final Logger log = LoggerFactory.getLogger(LocalReplica.class);

    private final String topic;
    private final int partition;
    private final LogManager logManager;

    public LocalReplica(String topic, int partition, File logDir, FlushPolicy flushPolicy) throws IOException {
        this.topic = topic;
        this.partition = partition;
        File partitionDir = new File(logDir, topic + "-" + partition);
        this.logManager = new LogManager(partitionDir, flushPolicy);
    }

    /**
     * 追加消息到本地副本
     * @return 写入的起始 offset
     */
    public long appendRecords(List<MessageRecord> records) throws IOException {
        return logManager.append(records);
    }

    /**
     * 读取消息
     */
    public List<MessageRecord> fetchRecords(long startOffset, int maxMessages, int maxBytes, long highWatermark) throws IOException {
        return logManager.read(startOffset, maxMessages, maxBytes, highWatermark);
    }

    /**
     * 获取 LEO (Log End Offset)
     */
    public long getLogEndOffset() {
        return logManager.getLogEndOffset();
    }

    public String getTopic() { return topic; }
    public int getPartition() { return partition; }

    public void close() throws IOException {
        logManager.close();
    }
}
