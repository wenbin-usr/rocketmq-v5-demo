package com.kyexpress.erp;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Lite Topic 生产者示例。
 *
 * 一条消息发送到父 Topic，并通过 setLiteTopic 指定子主题；
 * Broker 会把同一份消息多投递到 %LMQ%$parentTopic$liteTopic 对应的轻量队列。
 *
 * 运行前准备：
 * 1. broker.conf 开启 LMQ 多投递（Broker 默认关闭）：
 *      enableLmq = true
 *      enableMultiDispatch = true
 * 2. 创建父 Topic（message.type=LITE，lite.topic.expiration 为 liteTopic 空闲过期时间，单位分钟）：
 *      sh bin/mqadmin updateTopic -n 127.0.0.1:9876 -c DefaultCluster -t lite-parent-topic \
 *          -a "+message.type=LITE,+lite.topic.expiration=60"
 * 3. 创建消费组并绑定父 Topic（消费端需要）：
 *      sh bin/mqadmin updateSubGroup -n 127.0.0.1:9876 -c DefaultCluster -g lite-consumer-group-001 \
 *          --attributes "+lite.bind.topic=lite-parent-topic"
 *
 * 建议先启动 LiteTopicConsumerTest，再运行本类。
 */
public class LiteTopicProducerTest {
    private static final String ENDPOINTS = "127.0.0.1:8080";
    private static final String PARENT_TOPIC = "lite-parent-topic";
    private static final String LITE_TOPIC_A = "lite-topic-a";
    private static final String LITE_TOPIC_B = "lite-topic-b";

    public static void main(String[] args) throws ClientException, IOException, InterruptedException {
        ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
                .setEndpoints(ENDPOINTS)
                // 与现有 demo 保持一致：关闭 TLS，走明文 gRPC
                .enableSsl(false)
                .setRequestTimeout(Duration.ofSeconds(5))
                .build();

        ClientServiceProvider provider = ClientServiceProvider.loadService();

        // 生产者的 topic 填父 Topic，liteTopic 在每条消息上指定
        Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(clientConfiguration)
                .setTopics(PARENT_TOPIC)
                .build();

        try {
            // 模拟按会话/用户维度拆分的多个 liteTopic，复用同一个父 Topic
            for (int i = 1; i <= 3; i++) {
                send(provider, producer, LITE_TOPIC_A, "hello from lite-topic-a, seq=" + i);
            }
            for (int i = 1; i <= 2; i++) {
                send(provider, producer, LITE_TOPIC_B, "hello from lite-topic-b, seq=" + i);
            }
            System.out.println("全部消息发送完成");
        } finally {
            producer.close();
        }
    }

    private static void send(ClientServiceProvider provider, Producer producer,
                             String liteTopic, String body) throws ClientException {
        Message message = provider.newMessageBuilder()
                .setTopic(PARENT_TOPIC)
                // 关键：设置 liteTopic，Broker 会写入 INNER_MULTI_DISPATCH 并分发到 LMQ 队列
                .setLiteTopic(liteTopic)
                .setBody(body.getBytes(StandardCharsets.UTF_8))
                .addProperty("traceId", "lite-demo-" + System.currentTimeMillis())
                .build();

        SendReceipt sendReceipt = producer.send(message);
        System.out.println("消息发送成功！liteTopic=" + liteTopic
                + ", messageId=" + sendReceipt.getMessageId()
                + ", body=" + body);
    }
}
