package com.learnkafka;

import com.learnkafka.broker.KafkaBroker;
import com.learnkafka.cluster.*;
import com.learnkafka.consumer.GroupCoordinator;
import com.learnkafka.consumer.KafkaConsumer;
import com.learnkafka.model.MessageRecord;
import com.learnkafka.net.client.KafkaNettyClient;
import com.learnkafka.producer.KafkaProducer;
import com.learnkafka.util.FileUtil;

import java.io.File;
import java.util.*;

/**
 * 集群测试入口：启动 3 个 Broker，Controller，生产消费、副本同步测试
 */
public class MainClusterTest {

    private static final String BASE_DIR = "/tmp/learn-kafka-test";
    private static final String HOST = "127.0.0.1";
    private static final int[] PORTS = {9092, 9093, 9094};
    private static final String TEST_TOPIC = "test-topic";

    public static void main(String[] args) throws Exception {
        System.out.println("========================================");
        System.out.println("  Kafka 学习版 - 集群测试");
        System.out.println("========================================");

        // 清理旧数据
        FileUtil.deleteDir(new File(BASE_DIR));

        // ===================== 1. 创建共享元数据和 ISR 管理器 =====================
        ClusterMetadata metadata = new ClusterMetadata();
        IsrManager isrManager = new IsrManager();

        // ===================== 2. 创建 Controller =====================
        Controller controller = new Controller(0, metadata, isrManager);
        System.out.println("\n[1] Controller 创建完成 (Broker-0)");

        // ===================== 3. 启动 3 个 Broker =====================
        KafkaBroker[] brokers = new KafkaBroker[3];
        for (int i = 0; i < 3; i++) {
            String logDir = BASE_DIR + "/broker-" + i;
            BrokerNode node = new BrokerNode(i, HOST, PORTS[i], logDir);
            controller.registerBroker(node);

            brokers[i] = new KafkaBroker(i, HOST, PORTS[i], logDir, metadata, isrManager);
            brokers[i].start();
        }
        System.out.println("\n[2] 3 个 Broker 启动完成 (端口: 9092, 9093, 9094)");

        // 设置 Controller（仅 Broker-0）
        brokers[0].setController(controller);

        // ===================== 4. 创建 Topic =====================
        controller.createTopic(TEST_TOPIC, 2, 3);
        System.out.println("\n[3] Topic '" + TEST_TOPIC + "' 创建完成: 2 分区, 3 副本");

        // 初始化各 Broker 的本地分区
        for (KafkaBroker broker : brokers) {
            broker.initPartitions(TEST_TOPIC);
        }

        // 打印分区分配信息
        printPartitionInfo(metadata);

        // ===================== 5. 启动 Follower 同步 =====================
        for (KafkaBroker broker : brokers) {
            broker.startFollowerSync();
        }
        System.out.println("\n[4] Follower 同步任务已启动");

        // 等待同步任务初始化
        Thread.sleep(1000);

        // ===================== 6. 生产者发送消息 =====================
        System.out.println("\n[5] 开始生产消息...");
        KafkaNettyClient producerClient = new KafkaNettyClient();
        producerClient.init();
        KafkaProducer producer = new KafkaProducer(metadata, producerClient);

        int messageCount = 20;
        for (int i = 0; i < messageCount; i++) {
            try {
                String key = "key-" + i;
                String value = "Hello Kafka! Message #" + i;
                long offset = producer.send(TEST_TOPIC, key, value);
                System.out.println("  生产消息: key=" + key + ", offset=" + offset);
            } catch (Exception e) {
                System.out.println("  生产消息失败: " + e.getMessage());
            }
        }

        // 等待副本同步
        Thread.sleep(3000);

        // 打印 ISR 状态
        printIsrInfo(isrManager);

        // ===================== 7. 消费者消费消息 =====================
        System.out.println("\n[6] 开始消费消息...");
        KafkaNettyClient consumerClient = new KafkaNettyClient();
        consumerClient.init();

        GroupCoordinator coordinator = new GroupCoordinator(new File(BASE_DIR));

        KafkaConsumer consumer = new KafkaConsumer(
                "consumer-1", "test-group", TEST_TOPIC,
                metadata, consumerClient, coordinator);
        consumer.join();

        System.out.println("  消费者分配分区: " + consumer.getAssignedPartitions());

        // 拉取消息
        int pollCount = 0;
        int totalConsumed = 0;
        while (pollCount < 10 && totalConsumed < messageCount) {
            List<MessageRecord> records = consumer.poll();
            if (!records.isEmpty()) {
                for (MessageRecord rec : records) {
                    System.out.println("  消费消息: " + rec);
                    totalConsumed++;
                }
            }
            pollCount++;
            Thread.sleep(500);
        }

        // 提交 offset
        consumer.commitOffsets();
        System.out.println("  消费完成, 共消费 " + totalConsumed + " 条消息, offset 已提交");

        // ===================== 8. 故障切换测试 =====================
        System.out.println("\n[7] 模拟 Leader 故障切换...");

        // 找出当前 Leader
        String tp0 = TEST_TOPIC + "-0";
        int oldLeaderId = metadata.getLeader(tp0);
        System.out.println("  " + tp0 + " 当前 Leader: Broker-" + oldLeaderId);

        // 模拟 Leader 下线
        brokers[oldLeaderId].simulateDown();
        System.out.println("  Broker-" + oldLeaderId + " 已下线");

        // Controller 执行故障切换
        controller.handleBrokerDown(oldLeaderId);

        // 打印新的 Leader
        int newLeaderId = metadata.getLeader(tp0);
        System.out.println("  " + tp0 + " 新 Leader: Broker-" + newLeaderId);
        printPartitionInfo(metadata);

        // 等待 Follower 同步稳定
        Thread.sleep(2000);

        // 新 Leader 继续接收消息
        System.out.println("\n[8] 新 Leader 继续接收消息...");
        try {
            long offset = producer.send(TEST_TOPIC, 0, "failover-key", "failover-message");
            System.out.println("  故障切换后生产成功: offset=" + offset);
        } catch (Exception e) {
            System.out.println("  故障切换后生产失败: " + e.getMessage());
        }

        // ===================== 9. 清理 =====================
        System.out.println("\n[9] 清理资源...");
        producerClient.shutdown();
        consumerClient.shutdown();
        for (KafkaBroker broker : brokers) {
            if (broker.getMetadata().getBroker(broker.getBrokerId()).isAlive()) {
                broker.stop();
            }
        }

        System.out.println("\n========================================");
        System.out.println("  集群测试完成！");
        System.out.println("========================================");

        // 退出
        System.exit(0);
    }

    private static void printPartitionInfo(ClusterMetadata metadata) {
        System.out.println("\n  === 分区信息 ===");
        Map<String, Map<Integer, List<Replica>>> allTopics = metadata.getAllTopicPartitions();
        for (var topicEntry : allTopics.entrySet()) {
            String topic = topicEntry.getKey();
            for (var partEntry : topicEntry.getValue().entrySet()) {
                int partition = partEntry.getKey();
                String tp = topic + "-" + partition;
                int leader = metadata.getLeader(tp);
                List<Replica> replicas = partEntry.getValue();
                StringBuilder sb = new StringBuilder();
                sb.append("  ").append(tp).append(" | Leader: Broker-").append(leader);
                sb.append(" | Replicas: [");
                for (int i = 0; i < replicas.size(); i++) {
                    if (i > 0) sb.append(", ");
                    sb.append("Broker-").append(replicas.get(i).getBrokerId());
                    sb.append("(").append(replicas.get(i).getRole()).append(")");
                }
                sb.append("]");
                System.out.println(sb);
            }
        }
    }

    private static void printIsrInfo(IsrManager isrManager) {
        System.out.println("\n  === ISR 状态 ===");
        Map<String, Set<Integer>> allIsr = isrManager.getAllIsr();
        for (var entry : allIsr.entrySet()) {
            System.out.println("  " + entry.getKey() + " ISR: " + entry.getValue());
        }
    }
}
