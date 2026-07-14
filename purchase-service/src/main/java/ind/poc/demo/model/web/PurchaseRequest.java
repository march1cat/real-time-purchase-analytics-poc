package ind.poc.demo.model.web;

import lombok.*;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PurchaseRequest {

    private String userId;
    private String orderId;
    // 透過匯入同 package 或不同 package 的獨立模型
    private List<PurchaseItem> purchases;
}