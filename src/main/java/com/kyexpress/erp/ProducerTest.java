package com.kyexpress.erp;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

import java.io.IOException;
import java.time.Duration;

public class ProducerTest {
    public static void main(String[] args) throws ClientException, IOException {
        // 1. 客户端配置（RocketMQ 5.x 默认 gRPC 端口：8081）
//        SessionCredentialsProvider sessionCredentialsProvider =
//                new StaticSessionCredentialsProvider("aaabbb123", "aaa23bbbaaa");
        ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
                .setEndpoints("127.0.0.1:8080")
                // 默认 sslEnabled=true 会走 TLS，Wireshark 无法解析 gRPC；联调抓包时关闭，走明文 h2c
                .enableSsl(false)
                // 单次请求超时，默认 3s；调大后首次发送不易超时重试（注意别超过 Proxy 的 relay 超时，默认 5s）
                .setRequestTimeout(Duration.ofSeconds(5))
//                .setCredentialProvider(sessionCredentialsProvider)
                .build();

        // 2. 获取客户端服务提供者
        ClientServiceProvider provider = ClientServiceProvider.loadService();

        // 3. 定义Topic
        String topic = "test-topic1";

        // 4. 创建生产者
        Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(clientConfiguration)
                .setTopics(topic) // 绑定要发送的Topic
                .build();

        MessageDTO messageDTO = new MessageDTO();
        messageDTO.setTitle("title");
        messageDTO.setContent("content12");
        ObjectMapper objectMapper = new ObjectMapper();
        String jsonValue = objectMapper.writeValueAsString(messageDTO);

        try {
            // 5. 构建消息
            Message message = provider.newMessageBuilder()
                    .setTopic(topic) // 设置Topic
                    .setBody(jsonValue.getBytes()) // 消息体
                    .setTag("demo_tag_001") // 消息标签（可选）
                    .addProperty("traceId", "abc123")
                    .build();

            // 6. 发送同步消息
            SendReceipt sendReceipt = producer.send(message);
            System.out.println("消息发送成功！MessageId: " + sendReceipt.getMessageId());
        } catch (ClientException e) {
            System.err.println("消息发送失败：" + e.getMessage());
        } finally {
            // 7. 关闭生产者
            producer.close();
        }
    }
}
