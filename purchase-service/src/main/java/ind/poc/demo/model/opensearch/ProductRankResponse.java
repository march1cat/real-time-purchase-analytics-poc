package ind.poc.demo.model.opensearch;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProductRankResponse {
    private String ageGroup;
    private List<ProductRankDetail> topProducts;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ProductRankDetail {
        private String productId;
        private Integer totalQuantity;
    }
}