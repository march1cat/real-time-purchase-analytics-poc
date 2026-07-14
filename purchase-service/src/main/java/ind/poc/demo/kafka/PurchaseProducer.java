package ind.poc.demo.kafka;

import ind.poc.demo.model.kafka.KafkaPurchaseData;
import lombok.AllArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class PurchaseProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    @Value("${kafka.topics.producer.topic-purchases-items}")
    private String purchaseTopic;

    /**
     * 批次將購買資料發送至 Kafka Topic
     * @param kafkaPurchaseDatas 購買資料清單
     */
    public void producePurchase(List<KafkaPurchaseData> kafkaPurchaseDatas) {
        if (kafkaPurchaseDatas == null || kafkaPurchaseDatas.isEmpty()) {
            log.warn("KafkaPurchaseData list is null or empty, skip sending.");
            return;
        }

        log.info("Preparing to send {} purchase records to topic: {}", kafkaPurchaseDatas.size(), purchaseTopic);

        for (KafkaPurchaseData data : kafkaPurchaseDatas) {
            if (data == null) continue;

            // 使用 orderId 作為 Message Key，確保同一個訂單的資料進入同一個 Partition 依序處理
            String messageKey = data.getOrderId();

            kafkaTemplate.send(purchaseTopic, messageKey, data)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            log.debug("Successfully sent purchase record id: {} for order: {} to partition: {} with offset: {}",
                                    data.getId(), messageKey, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                        } else {
                            log.error("Failed to send purchase record id: {} for order: {} due to: {}",
                                    data.getId(), messageKey, ex.getMessage(), ex);
                        }
                    });
        }
        log.info("Finished triggering async produce for {} records.", kafkaPurchaseDatas.size());
    }
}