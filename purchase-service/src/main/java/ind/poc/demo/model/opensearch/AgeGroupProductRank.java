package ind.poc.demo.model.opensearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AgeGroupProductRank {

    @JsonProperty("age_group")
    private String ageGroup;

    private String productId;

    @JsonProperty("total_quantity")
    private Integer totalQuantity;

    @JsonProperty("doc_id")
    private String docId;
}