package com.kyexpress.erp;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageBuilder;
import org.apache.rocketmq.client.apis.producer.SendReceipt;
import org.apache.rocketmq.client.java.message.MessageBuilderImpl;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;

public class DelayProducerTest {
    public static void main(String[] args) throws ClientException {

        // 1. 客户端配置（RocketMQ 5.x 默认 gRPC 端口：8081）
//        SessionCredentialsProvider sessionCredentialsProvider =
//                new StaticSessionCredentialsProvider("aaabbb123", "aaa23bbbaaa");
        ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
                .setEndpoints("127.0.0.1:8080")
//                .setCredentialProvider(sessionCredentialsProvider)
                .build();

        // 2. 获取客户端服务提供者
        ClientServiceProvider provider = ClientServiceProvider.loadService();

        // 3. 定义Topic
        String topic = "delay-topic-001";

        // 4. 创建生产者
        org.apache.rocketmq.client.apis.producer.Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(clientConfiguration)
                .setTopics(topic) // 绑定要发送的Topic
                .build();

        //定时/延时消息发送
        MessageBuilder messageBuilder = new MessageBuilderImpl();;
        //以下示例表示：延迟时间为10分钟之后的Unix时间戳。
        Long deliverTimeStamp = System.currentTimeMillis() + 30 * 1000;
        Message message = messageBuilder.setTopic(topic)
                //设置消息索引键，可根据关键字精确查找某条消息。
                .setKeys("messageKey")
                //设置消息Tag，用于消费端根据指定Tag过滤消息。
                .setTag("tag-001")
                .setDeliveryTimestamp(deliverTimeStamp)
                //消息体
                .setBody("messageBody".getBytes())
                .build();
        try {
            //发送消息，需要关注发送结果，并捕获失败等异常。
            SendReceipt sendReceipt = producer.send(message);

            System.out.println(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()) + " " + sendReceipt);
            producer.close();
        } catch (ClientException e) {
            e.printStackTrace();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
