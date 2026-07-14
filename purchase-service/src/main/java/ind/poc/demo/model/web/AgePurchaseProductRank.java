package ind.poc.demo.model.web;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AgePurchaseProductRank {
    private String productId;
    private String productName;
    private BigDecimal price;
    private Integer totalQuantity;
}