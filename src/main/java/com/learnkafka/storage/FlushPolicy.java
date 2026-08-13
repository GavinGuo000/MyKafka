package com.learnkafka.storage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileDescriptor;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 刷盘策略：基于消息数量、时间间隔控制 fsync
 * 模拟 Kafka 基于 PageCache 刷盘机制，不每次写就 fsync
 */
public class FlushPolicy {
    private static final Logger log = LoggerFactory.getLogger(FlushPolicy.class);

    private final int flushMessages;      // 累计多少条消息触发刷盘
    private final long flushIntervalMs;   // 距离上次刷盘超过多少 ms 触发刷盘

    private final AtomicLong messagesSinceFlush = new AtomicLong(0);
    private volatile long lastFlushTime = System.currentTimeMillis();

    public FlushPolicy(int flushMessages, long flushIntervalMs) {
        this.flushMessages = flushMessages;
        this.flushIntervalMs = flushIntervalMs;
    }

    /**
     * 默认策略：1000 条消息或 1000ms 刷盘一次
     */
    public FlushPolicy() {
        this(1000, 1000);
    }

    /**
     * 记录一次写入，判断是否需要刷盘
     * @param messageCount 本次写入的消息数
     * @return true 表示需要刷盘
     */
    public boolean shouldFlush(int messageCount) {
        long count = messagesSinceFlush.addAndGet(messageCount);
        long elapsed = System.currentTimeMillis() - lastFlushTime;

        if (count >= flushMessages || elapsed >= flushIntervalMs) {
            messagesSinceFlush.set(0);
            lastFlushTime = System.currentTimeMillis();
            return true;
        }
        return false;
    }

    /**
     * 执行刷盘
     */
    public void doFlush(FileDescriptor fd) {
        try {
            fd.sync();
            messagesSinceFlush.set(0);
            lastFlushTime = System.currentTimeMillis();
        } catch (IOException e) {
            log.error("fsync failed", e);
        }
    }

    public int getFlushMessages() { return flushMessages; }
    public long getFlushIntervalMs() { return flushIntervalMs; }
}
