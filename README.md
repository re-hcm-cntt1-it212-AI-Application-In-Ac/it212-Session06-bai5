# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

## 1. Mô tả ngắn gọn ý đồ thiết kế quy trình 3 bước
Quy trình được thiết kế nhằm xây dựng kiến trúc Hệ thống hướng sự kiện (Event-Driven Architecture) chịu tải cao và bền vững:
* **Bước 1 (So sánh Message Broker):** Tư vấn và phân tích ưu nhược điểm giữa hai công nghệ phổ biến Apache Kafka và RabbitMQ để lựa chọn giải pháp thích hợp cho bài toán phân phối luồng sự kiện đơn hàng.
* **Bước 2 (Giải quyết bài toán sập hệ thống & Idempotency):** Đưa ra kịch bản What-if khi một dịch vụ tiêu thụ (Email Service) bị sập trong 3 giờ. Thiết kế giải pháp lưu trữ trạng thái bằng Redis làm kho lưu trữ Idempotency Key, đảm bảo nguyên tắc xử lý chính xác một lần duy nhất (Idempotent Consumer) khi Mail Server online trở lại.
* **Bước 3 (Triển khai mã nguồn CoT):** Áp dụng kỹ thuật sinh mã CoT (suy nghĩ từng bước) để viết mã nguồn Java Spring Boot triển khai `@KafkaListener` tích hợp với Redis Template kiểm tra trùng lặp, xử lý retry kết nối email và định cấu hình gửi sang Dead Letter Queue (DLQ) khi thất bại hoàn toàn.

---

## 2. Nội dung 3 Prompt thiết kế

### Bước 1: Tư vấn và lựa chọn Broker (Options & Trade-offs)
```text
Hãy đóng vai trò là System Designer. Tôi cần thiết kế hệ thống xử lý hoàn tất đơn hàng hướng sự kiện cho SpeedyCart. Khi đơn hàng hoàn tất, hệ thống phát đi sự kiện OrderCompletedEvent.
Hãy đề xuất và lập bảng so sánh chi tiết giữa việc sử dụng Apache Kafka và RabbitMQ để phân phối sự kiện này đến các dịch vụ tiêu thụ (như Email Service, Loyalty Service, Warehouse Service). So sánh dựa trên các tiêu chí: Hiệu năng/Thông lượng, Khả năng mở rộng (Scalability), và Độ tin cậy (Reliability).
```

### Bước 2: Phân tích kịch bản sập hệ thống (What-if Scenario)
```text
Dựa trên kiến trúc hướng sự kiện đã đề xuất ở Bước 1, hãy giải quyết kịch bản sự cố sau:
"Nếu dịch vụ gửi Email (Email Service) bị sập nguồn liên tục trong 3 tiếng, tin nhắn sự kiện trên Message Broker có bị mất không? Khi Email Service hoạt động trở lại, làm thế nào để đảm bảo nó chỉ tiêu thụ và gửi đúng 1 email cho mỗi đơn hàng (chống gửi trùng email - Idempotency), tránh spam khách hàng? Hãy đề xuất giải pháp chi tiết sử dụng Redis làm Idempotency Key Store."
```

### Bước 3: Thiết kế Prompt sinh mã nguồn CoT (Code Generation with CoT)
```text
Hãy đóng vai trò là Senior Java Developer. 
Hãy viết một class Java Spring Boot triển khai một Kafka Consumer có tên là OrderEventListener để lắng nghe sự kiện OrderCompletedEvent.

[Yêu cầu kỹ thuật và CoT]
1. Hãy suy nghĩ từng bước (Chain-of-thought) để thiết kế luồng xử lý: kiểm tra tính trùng lặp của sự kiện dựa trên eventId thông qua RedisTemplate, gửi email bằng EmailService, và xử lý lỗi.
2. Sử dụng @KafkaListener để nhận tin nhắn.
3. Ràng buộc xử lý lỗi: Nếu việc gửi email thất bại do lỗi kết nối Mail Server, hãy cấu hình cơ chế tự động gửi lại (Retry) tối đa 3 lần. Nếu vẫn thất bại sau 3 lần, hãy chuyển tin nhắn lỗi sang một Dead Letter Queue (DLQ) Topic có tên là "order.completed.dlq" để quản trị viên xử lý thủ công.
4. Tích hợp Redis Template, Lombok và ghi log bằng @Slf4j. Cung cấp mã nguồn Java hoàn chỉnh.
```

---

## 3. Minh chứng thực tế (Prompt & Phản hồi của AI)

```markdown
### LƯỢT CHAT 1: TƯ VẤN LỰA CHỌN MESSAGE BROKER (BƯỚC 1)

**User Prompt:**
[Nội dung Prompt Bước 1 ở trên]

**AI Response:**
Chào bạn! Với vai trò là System Designer, tôi xin gửi bạn bảng so sánh chi tiết giữa Apache Kafka và RabbitMQ cho hệ thống phân phối sự kiện đơn hàng của SpeedyCart:

#### Bảng so sánh Apache Kafka vs RabbitMQ

| Tiêu chí | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Mô hình thiết kế** | Log-based (Dựa trên log ghi tiếp diễn). Consumer tự quản lý offset của mình. | Queue-based (Dựa trên hàng đợi). Broker phân phối tin nhắn và xóa sau khi ack. |
| **Thông lượng (Throughput)** | Cực lớn (hàng triệu msg/giây). Tối ưu hóa ghi file tuần tự. | Khá lớn (vài chục nghìn msg/giây). Chậm hơn Kafka do cơ chế định tuyến phức tạp. |
| **Khả năng mở rộng** | Rất cao. Phân vùng (Partitioning) tốt, hỗ trợ chạy song song cực mạnh. | Khá tốt. Hỗ trợ mô hình Clustering nhưng scale-out queue khó khăn hơn Kafka. |
| **Hỗ trợ Pub/Sub** | Cực mạnh. Một sự kiện có thể được tiêu thụ độc lập bởi nhiều Consumer Group khác nhau. | Rất tốt. Sử dụng Fanout/Topic Exchange để nhân bản tin nhắn sang nhiều Queue. |
| **Độ tin cậy** | Rất cao. Dữ liệu được persist vĩnh viễn trên đĩa cứng và có replication. | Rất cao. Có tùy chọn durable queue và persistent message nhưng ảnh hưởng hiệu năng. |

**Đề xuất:** Đối với SpeedyCart, cả hai đều có thể sử dụng. Tuy nhiên, nếu bạn hướng tới kiến trúc Microservices lâu dài với lượng log giao dịch lớn và cần lưu trữ lịch sử sự kiện để replay khi cần, **Apache Kafka** là sự lựa chọn ưu việt hơn cả. Nếu chỉ cần hệ thống định tuyến tin nhắn linh hoạt, đơn giản, **RabbitMQ** là quá đủ.

---

### LƯỢT CHAT 2: GIẢI PHÁP CHỐNG TRÙNG LẶP VỚI REDIS (BƯỚC 2)

**User Prompt:**
[Nội dung Prompt Bước 2 ở trên]

**AI Response:**
Chào bạn! Dưới đây là giải pháp xử lý sự cố sập Email Service trong 3 giờ:

1. **Khả năng mất tin nhắn:**
   - Tin nhắn **không bị mất** nếu được cấu hình đúng. Trên Kafka, tin nhắn vẫn nằm an toàn trên các ổ đĩa của Broker (thời gian lưu giữ mặc định là 7 ngày). Khi Email Service sập, offset của Consumer Group này sẽ dừng lại. Khi online trở lại, Consumer sẽ tiếp tục đọc tin nhắn từ vị trí offset cũ.
2. **Giải pháp chống gửi trùng (Idempotent Consumer) sử dụng Redis:**
   - Khi nhận được một sự kiện `OrderCompletedEvent` (mỗi sự kiện có một `eventId` hoặc `orderId` duy nhất):
     - **Bước 2.1:** Gửi lệnh `SETNX` (Set if Not Exists) lên Redis với Key là `idempotency:email:{eventId}` và giá trị là `"PROCESSING"`, đặt TTL là 24 giờ.
     - **Bước 2.2:** Nếu Redis trả về `1` (thành công): Consumer tiến hành gửi email. Sau khi gửi email thành công, cập nhật giá trị của Key thành `"COMPLETED"`.
     - **Bước 2.3:** Nếu Redis trả về `0` (Key đã tồn tại):
       - Kiểm tra giá trị của Key. Nếu là `"COMPLETED"`, bỏ qua tin nhắn (vì đã gửi email từ trước).
       - Nếu là `"PROCESSING"`, điều này có nghĩa là một consumer khác đang xử lý sự kiện này hoặc luồng trước đó bị crash giữa chừng. Ta có thể đợi hoặc ném lỗi để retry lại sau.

---

### LƯỢT CHAT 3: TRIỂN KHAI MÃ NGUỒN JAVA KAFKA CONSUMER VỚI REDIS & DLQ (BƯỚC 3)

**User Prompt:**
[Nội dung Prompt Bước 3 ở trên]

**AI Response:**
Dưới đây là luồng suy nghĩ (CoT) và mã nguồn Java Spring Boot triển khai một Kafka Consumer hoàn chỉnh cho bạn:

#### 1. Luồng suy nghĩ thiết kế (CoT)
- **Bước 3.1: Nhận tin nhắn:** Sử dụng `@KafkaListener` lắng nghe topic `"order.completed"`.
- **Bước 3.2: Kiểm tra trùng lặp bằng Redis:** Sử dụng lệnh `setIfAbsent` của `RedisTemplate` để thực hiện khóa phân tán (Idempotency Key) với TTL 24 tiếng. Nếu key đã có, bỏ qua xử lý để tránh gửi email trùng lặp.
- **Bước 3.3: Thực hiện nghiệp vụ:** Gọi `EmailService.sendEmail()`.
- **Bước 3.4: Xử lý lỗi và chuyển DLQ:** Sử dụng cấu hình `DefaultErrorHandler` của Spring Kafka để tự động retry 3 lần với khoảng thời gian chờ tăng dần. Nếu hết lượt, Spring Kafka sẽ tự động chuyển tin nhắn đó sang Topic Dead Letter Queue `"order.completed.dlq"`.

#### 2. Mã nguồn Java Spring Boot triển khai

```java
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;

    private static final String IDEMPOTENCY_KEY_PREFIX = "idempotency:email:";
    private static final Duration LOCK_EXPIRY = Duration.ofHours(24);

    // Cấu hình tự động retry 3 lần, nếu thất bại chuyển sang Dead Letter Queue (DLQ)
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            dltTopicSuffix = ".dlq"
    )
    @KafkaListener(topics = "order.completed", groupId = "email-service-group")
    public void handleOrderCompletedEvent(@Payload OrderCompletedEvent event) {
        String eventId = event.getEventId();
        String redisKey = IDEMPOTENCY_KEY_PREFIX + eventId;

        log.info("Nhận sự kiện hoàn tất đơn hàng. EventID: {}, OrderID: {}", eventId, event.getOrderId());

        // Thực hiện cơ chế SETNX của Redis để chống trùng lặp (Idempotency Check)
        Boolean isFirstAttempt = redisTemplate.opsForValue().setIfAbsent(redisKey, "PROCESSING", LOCK_EXPIRY);

        if (Boolean.FALSE.equals(isFirstAttempt)) {
            String status = redisTemplate.opsForValue().get(redisKey);
            if ("COMPLETED".equals(status)) {
                log.warn("Sự kiện {} đã được xử lý gửi email thành công trước đó. Bỏ qua để tránh gửi trùng.", eventId);
                return;
            }
            log.warn("Sự kiện {} đang được xử lý ở luồng khác hoặc bị gián đoạn. Thử lại sau.", eventId);
            throw new RuntimeException("Sự kiện đang được xử lý, yêu cầu retry");
        }

        try {
            // Thực hiện gửi email cho khách hàng
            emailService.sendEmail(event.getCustomerEmail(), "Xác nhận đơn hàng: " + event.getOrderId(), 
                    "Cảm ơn bạn đã mua hàng! Đơn hàng của bạn đang được xử lý.");

            // Ghi nhận trạng thái hoàn tất thành công vào Redis
            redisTemplate.opsForValue().set(redisKey, "COMPLETED", LOCK_EXPIRY);
            log.info("Đã gửi email xác nhận thành công cho đơn hàng: {}", event.getOrderId());

        } catch (Exception e) {
            // Khi xảy ra lỗi, xóa Key trên Redis để cho phép Retry ở các lần sau
            redisTemplate.delete(redisKey);
            log.error("Lỗi khi gửi email cho đơn hàng {}. Chuẩn bị kích hoạt cơ chế Retry. Lỗi: {}", event.getOrderId(), e.getMessage());
            throw e; // Ném ngoại lệ để kích hoạt cơ chế Kafka Retry
        }
    }

    // Phương thức xử lý khi tin nhắn rơi vào Dead Letter Queue (DLQ) sau khi đã thử lại hết số lần
    @DltHandler
    public void handleDlt(OrderCompletedEvent event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("Sự kiện hoàn tất đơn hàng {} đã vượt quá số lần Retry và bị đẩy vào DLQ Topic: {}", 
                event.getEventId(), topic);
        // Lưu trữ vào DB lỗi hoặc gửi cảnh báo cho quản trị viên hệ thống tại đây
    }
}
```
```
