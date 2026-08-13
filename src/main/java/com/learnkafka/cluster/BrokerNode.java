package com.learnkafka.cluster;

import java.io.Serializable;

/**
 * Broker 节点元数据：描述集群中一个 Broker 实例
 */
public class BrokerNode implements Serializable {
    private static final long serialVersionUID = 1L;

    private final int brokerId;
    private final String host;
    private final int port;
    private final String logDir;   // 本地日志目录
    private volatile boolean alive = true;

    public BrokerNode(int brokerId, String host, int port, String logDir) {
        this.brokerId = brokerId;
        this.host = host;
        this.port = port;
        this.logDir = logDir;
    }

    public int getBrokerId() { return brokerId; }
    public String getHost() { return host; }
    public int getPort() { return port; }
    public String getLogDir() { return logDir; }
    public boolean isAlive() { return alive; }
    public void setAlive(boolean alive) { this.alive = alive; }

    @Override
    public String toString() {
        return "BrokerNode{id=" + brokerId + ", host=" + host + ", port=" + port + ", alive=" + alive + "}";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        BrokerNode that = (BrokerNode) o;
        return brokerId == that.brokerId;
    }

    @Override
    public int hashCode() {
        return Integer.hashCode(brokerId);
    }
}
