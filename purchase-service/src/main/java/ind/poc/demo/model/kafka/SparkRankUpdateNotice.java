package ind.poc.demo.model.kafka;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SparkRankUpdateNotice {
    // Spark 計算完後，告訴我們是哪一個年齡層更新了 (例如: "20", "30", "40", "50")
    // 如果 Spark 是一次更新全部，這個欄位也可以是 "ALL"
    private String ageGroup;
}