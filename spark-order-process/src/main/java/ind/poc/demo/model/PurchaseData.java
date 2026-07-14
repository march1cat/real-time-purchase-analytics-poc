package ind.poc.demo.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor  // Spark Bean Encoder 需要無參數建構子
@AllArgsConstructor
public class PurchaseData {
    private String id;
    private String userId;
    private String orderId;
    private String productId;
    private BigDecimal price;
    private int quantity;
    private double createdAt;
    private String createdBy;
    private String userName;
    private int userAge;
    private String userGender;
    private String userRegion;
}
