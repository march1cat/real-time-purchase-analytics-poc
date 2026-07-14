package ind.poc.demo.model.kafka;

import lombok.*;
import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class KafkaPurchaseData {

    private String id;
    private String userId;
    private String orderId;
    private String productId;
    private BigDecimal price;
    private Integer quantity;
    private Instant createdAt;
    private String createdBy;

    // 新增 User 相關欄位
    private String userName;
    private Integer userAge;
    private String userGender;
    private String userRegion;
}