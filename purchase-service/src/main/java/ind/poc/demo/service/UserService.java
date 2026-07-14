package ind.poc.demo.service;

import ind.poc.demo.model.database.User;
import ind.poc.demo.model.web.UserInformation;
import ind.poc.demo.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class UserService {

    private final UserRepository userRepository;

    /**
     * 透過 User ID 取得未被軟刪除的使用者資料
     * @param userId 使用者ID
     * @return UserInformation
     */
    @Transactional(readOnly = true)
    public UserInformation GetUser(String userId) {
        User user = userRepository.findByIdAndIsDeleteFalse(userId)
                .orElseThrow(() -> new IllegalArgumentException("User not found or has been deleted: " + userId));

        return UserInformation.builder()
                .id(user.getId())
                .name(user.getName())
                .age(user.getAge())
                .gender(user.getGender())
                .region(user.getRegion())
                .build();
    }
}