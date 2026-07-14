package ind.poc.demo.kafka;

import ind.poc.demo.model.kafka.SparkRankUpdateNotice;
import ind.poc.demo.service.SseBroadcasterService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Arrays;

@Slf4j
@Component
@RequiredArgsConstructor
public class PurchaseConsumer {

    private final SseBroadcasterService sseBroadcasterService;
    private final ObjectMapper objectMapper;

    // 監聽來自 Spark 計算完成後的特定通知 Topic
    @KafkaListener(
            topics = "${kafka.topics.consumer.topic-product-summary-updated}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumePurchaseEvent(ConsumerRecord<String, String> record) {
        try {
            log.info("Received Rank Update Notice from Spark. Topic: {}, Partition: {}", record.topic(), record.partition());

            // 1. 解析 Spark 的完工通知訊息
            SparkRankUpdateNotice notice = objectMapper.readValue(record.value(), SparkRankUpdateNotice.class);

            if (notice == null || notice.getAgeGroup() == null) {
                return;
            }

            String targetGroup = notice.getAgeGroup();

            // 2. 判斷是單一年齡層更新，還是全部更新
            if ("ALL".equalsIgnoreCase(targetGroup)) {
                log.info("Spark notified: ALL age groups updated. Broadcasting to all clients...");
                for (String age : Arrays.asList("20", "30", "40", "50")) {
                    sseBroadcasterService.broadcastLatestRank(age);
                }
            } else {
                log.info("Spark notified: Age group [{}] updated. Broadcasting...", targetGroup);
                // 觸發特定年齡層的 SSE 廣播更新，這時去 OpenSearch 撈出來的就會是 Spark 算好的最新精確排行！
                sseBroadcasterService.broadcastLatestRank(targetGroup);
            }

        } catch (Exception e) {
            log.error("Error processing Spark update notice for SSE broadcasting", e);
        }
    }
}