package ind.poc.demo.model.web;

import lombok.*;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PurchaseResponse {

    private Boolean isSuccess;
    private String message;
}