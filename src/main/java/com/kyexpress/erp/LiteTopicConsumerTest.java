package com.kyexpress.erp;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.LitePushConsumer;
import org.apache.rocketmq.client.apis.consumer.OffsetOption;
import org.apache.rocketmq.client.java.exception.LiteSubscriptionQuotaExceededException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Lite Topic 消费者示例（需要 rocketmq-client-java 5.2.0+，使用 LitePushConsumer）。
 *
 * 与普通 PushConsumer 的区别：
 * 1. 通过 bindTopic 绑定父 Topic，而不是 setSubscriptionExpressions；
 * 2. 用 subscribeLite 动态订阅具体的 liteTopic，可指定消费位点策略；
 * 3. 服务端按 clientId 做事件派发 + 长轮询，无需客户端维护大量 liteTopic 的队列。
 *
 * 运行前准备见 LiteTopicProducerTest 类注释（broker.conf、父 Topic、消费组）。
 * 注意：消费组必须通过 lite.bind.topic 绑定到父 Topic，否则 proxy/broker 会拒绝消费。
 */
public class LiteTopicConsumerTest {
    private static final String ENDPOINTS = "127.0.0.1:8080";
    private static final String PARENT_TOPIC = "lite-parent-topic";
    private static final String CONSUMER_GROUP = "lite-consumer-group-001";
    private static final String LITE_TOPIC_A = "lite-topic-a";
    private static final String LITE_TOPIC_B = "lite-topic-b";

    public static void main(String[] args) throws ClientException, IOException, InterruptedException {
        ClientServiceProvider provider = ClientServiceProvider.loadService();

        ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
                .setEndpoints(ENDPOINTS)
                .enableSsl(false)
                .setRequestTimeout(Duration.ofSeconds(5))
                .build();

        LitePushConsumer litePushConsumer = provider.newLitePushConsumerBuilder()
                .setClientConfiguration(clientConfiguration)
                .setConsumerGroup(CONSUMER_GROUP)
                // 绑定父 Topic
                .bindTopic(PARENT_TOPIC)
                .setMessageListener(messageView -> {
                    String liteTopic = messageView.getLiteTopic().orElse("<none>");
                    ByteBuffer body = messageView.getBody();
                    byte[] bytes = new byte[body.remaining()];
                    body.get(bytes);
                    String content = new String(bytes, StandardCharsets.UTF_8);

                    System.out.println("收到消息！liteTopic=" + liteTopic
                            + ", messageId=" + messageView.getMessageId()
                            + ", deliveryAttempt=" + messageView.getDeliveryAttempt()
                            + ", body=" + content);
                    // 返回 SUCCESS 才会 ack 并推进该 liteTopic 的消费位点；
                    // lite topic 没有重试 Topic/DLQ，失败时消息会在不可见时间到期后重新投递
                    return ConsumeResult.SUCCESS;
                })
                .build();

        try {
            // MIN_OFFSET：从最早的消息开始消费，便于先发消息再启消费者也能看到历史消息；
            // 不传 OffsetOption 时，首次消费默认从最新位点（MAX）开始。
            // 重复执行本示例会重新从 0 消费（服务端会重置该 liteTopic 的消费位点）。
            litePushConsumer.subscribeLite(LITE_TOPIC_A, OffsetOption.MIN_OFFSET);
            litePushConsumer.subscribeLite(LITE_TOPIC_B, OffsetOption.MIN_OFFSET);
            // 动态取消订阅：litePushConsumer.unsubscribeLite(LITE_TOPIC_B);
            System.out.println("已订阅 liteTopic: " + litePushConsumer.getLiteTopicSet());
        } catch (LiteSubscriptionQuotaExceededException e) {
            // 订阅数量超过 lite.sub.client.quota 配额时抛出，需要退订不用的 liteTopic
            System.err.println("lite 订阅配额不足：" + e.getMessage());
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                litePushConsumer.close();
            } catch (IOException ignored) {
            }
        }));

        // 阻塞主线程，保持消费
        Thread.sleep(Long.MAX_VALUE);
    }
}
