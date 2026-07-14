package ind.poc.demo.analytics;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.Serializable;
import java.util.Properties;

/**
 * 用於在 Spark Executor 端單例發送 Kafka 通知
 */
public class KafkaNoticeProducer implements Serializable {

    private static volatile KafkaProducer<String, String> producer = null;

    private static KafkaProducer<String, String> getProducer() {
        if (producer == null) {
            synchronized (KafkaNoticeProducer.class) {
                if (producer == null) {
                    Properties props = new Properties();
                    // 請根據您的環境調整 Kafka Broker 地址
                    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "192.168.0.186:9092");
                    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                    producer = new KafkaProducer<>(props);
                }
            }
        }
        return producer;
    }

    /**
     * 發送通知訊息
     */
    public static void sendNotice(String topic, String ageGroup) {
        try {
            // 為了符合後端 Spring Boot 消費者的 DTO 結構，組裝成 JSON 字串
            String jsonPayload = String.format("{\"ageGroup\":\"%s\"}", ageGroup);

            ProducerRecord<String, String> record = new ProducerRecord<>(topic, ageGroup, jsonPayload);
            getProducer().send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("❌ Spark 發送 Kafka 通知失敗: " + exception.getMessage());
                } else {
                    System.out.println("✨ Spark 已成功發送更新通知到 Kafka -> Topic: " + metadata.topic() + ", AgeGroup: " + ageGroup);
                }
            });
        } catch (Exception e) {
            System.err.println("❌ 建立或發送 Kafka 通知時發生異常: " + e.getMessage());
        }
    }
}