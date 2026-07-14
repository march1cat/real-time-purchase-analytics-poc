package ind.poc.demo.repository;

import ind.poc.demo.model.database.User;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Optional;

@Repository
public interface UserRepository extends JpaRepository<User, String> {

    // 查詢未被軟刪除的使用者
    List<User> findByIsDeleteFalse();

    // 根據 ID 查詢未被軟刪除的特定使用者
    Optional<User> findByIdAndIsDeleteFalse(String id);

    // 根據地區查詢未被軟刪除的使用者
    List<User> findByRegionAndIsDeleteFalse(String region);

    // 軟刪除特定 ID 的使用者資料
    @Modifying
    @Query("UPDATE User u SET u.isDelete = true, u.updatedAt = CURRENT_TIMESTAMP WHERE u.id = ?1")
    void softDeleteById(String id);
}