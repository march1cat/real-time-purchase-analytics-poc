package ind.poc.demo.model.web;

import lombok.*;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserInformation {
    private String id;
    private String name;
    private Integer age;
    private String gender;
    private String region;
}