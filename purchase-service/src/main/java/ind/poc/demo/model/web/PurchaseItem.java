package ind.poc.demo.model.web;

import lombok.*;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PurchaseItem {
    private String productId;
    private Integer quantity;
}