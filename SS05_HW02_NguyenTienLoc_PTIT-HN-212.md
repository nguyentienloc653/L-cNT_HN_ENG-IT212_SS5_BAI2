# BÀI 2: Tối ưu Prompt (Multiple Options + Trade-offs + What-if Scenario)

## 1. Prompt sau khi tối ưu

```text
Hãy đóng vai trò là Solution Architect kiêm Senior Java/Spring Boot Engineer có kinh nghiệm thiết kế hệ thống phân tán quy mô lớn.

Bối cảnh:

Tôi đang xây dựng Notification Service cho hệ thống thương mại điện tử. Hệ thống cần gửi Email và SMS đến khoảng 1 triệu người dùng khi có chương trình khuyến mãi.

Yêu cầu:

- Không được xử lý đồng bộ (Synchronous) trong request API vì dễ gây timeout.
- Hệ thống cần hỗ trợ xử lý bất đồng bộ (Asynchronous Processing).
- Cần đánh giá khả năng mở rộng (Scalability), hiệu năng và khả năng chịu tải cao.
- Công nghệ nền: Java 17, Spring Boot.

Hãy thực hiện theo quy trình dưới đây:

Bước 1: Multiple Options

Đề xuất ít nhất 3 phương án kiến trúc khác nhau cho xử lý bất đồng bộ, ví dụ:

Phương án 1:
- Spring @Async + ThreadPoolTaskExecutor

Phương án 2:
- Message Queue (RabbitMQ)

Phương án 3:
- Distributed Streaming (Apache Kafka)

Có thể đề xuất thêm nếu phù hợp.

------------------------------------------------

Bước 2: Trade-offs Analysis

Lập bảng so sánh chi tiết cho từng phương án theo các tiêu chí:

- Độ phức tạp triển khai
- Khả năng mở rộng
- Throughput
- Độ trễ
- Khả năng retry
- Khả năng chống mất dữ liệu
- Chi phí vận hành
- Khả năng monitoring
- Phù hợp với 1 triệu người dùng

Đưa ra ưu điểm, nhược điểm và trường hợp sử dụng phù hợp.

------------------------------------------------

Bước 3: What-if Scenario Analysis

Phân tích các tình huống giả định:

Tình huống 1:
- Nếu có 1 triệu request gửi đồng thời trong 30 giây thì chuyện gì xảy ra?

Tình huống 2:
- Nếu Email Provider bị chậm hoặc ngừng phản hồi thì hệ thống xử lý thế nào?

Tình huống 3:
- Nếu Message Queue đầy hoặc Consumer chết thì xử lý thế nào?

Tình huống 4:
- Nếu cần mở rộng lên 10 triệu người dùng thì kiến trúc thay đổi ra sao?

------------------------------------------------

Bước 4:

Sau khi phân tích xong mới chọn phương án tối ưu nhất và giải thích lý do.

Cuối cùng sinh:

- Sơ đồ kiến trúc
- Mã nguồn Java Spring Boot minh họa
- Cấu hình queue/topic và retry mechanism
```

---

## 2. Bảng so sánh giải pháp kiến trúc do AI sinh ra

```text
+----------------------+----------------+----------------+----------------+
| Tiêu chí             | @Async         | RabbitMQ       | Kafka          |
+----------------------+----------------+----------------+----------------+
| Độ phức tạp          | Thấp           | Trung bình     | Cao            |
| Khả năng mở rộng     | Thấp           | Tốt            | Rất cao        |
| Throughput           | Trung bình     | Cao            | Rất cao        |
| Độ trễ               | Thấp           | Thấp           | Trung bình     |
| Retry                | Hạn chế        | Tốt            | Rất tốt        |
| Chống mất dữ liệu    | Kém            | Tốt            | Rất tốt        |
| Monitoring           | Cơ bản         | Tốt            | Rất tốt        |
| Vận hành             | Dễ             | Trung bình     | Phức tạp       |
| Phù hợp 1 triệu user | Không phù hợp  | Tương đối tốt  | Rất phù hợp    |
+----------------------+----------------+----------------+----------------+
```

---

## 3. Mã nguồn Java minh họa phương án tối ưu (Kafka + Spring Boot)

```java
@RestController
@RequestMapping("/notification")
@RequiredArgsConstructor
public class NotificationController {

    private final NotificationProducer producer;

    @PostMapping("/send")
    public ResponseEntity<String> sendPromotion() {

        producer.publish(
                new NotificationMessage(
                        "promotion",
                        "Big Sale 50%"
                )
        );

        return ResponseEntity.ok(
                "Notification queued successfully"
        );
    }
}
```

```java
@Service
@RequiredArgsConstructor
public class NotificationProducer {

    private final KafkaTemplate<String,
            NotificationMessage> kafkaTemplate;

    public void publish(
            NotificationMessage message
    ) {
        kafkaTemplate.send(
                "promotion-topic",
                message
        );
    }
}
```

```java
@Service
@KafkaListener(
        topics = "promotion-topic",
        groupId = "notification-group"
)
public class NotificationConsumer {

    @Autowired
    private EmailService emailService;

    @Autowired
    private SmsService smsService;

    public void consume(
            NotificationMessage message
    ) {

        emailService.send(
                message.getContent());

        smsService.send(
                message.getContent());
    }
}
```

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092

    consumer:
      group-id: notification-group
      auto-offset-reset: earliest

    producer:
      retries: 5
```

### Kết luận

Đối với bài toán gửi Email/SMS cho khoảng **1 triệu người dùng**, giải pháp **Kafka + Consumer Scaling + Retry + Dead Letter Queue (DLQ)** phù hợp nhất vì:

* Throughput rất cao
* Dễ scale ngang
* Chịu tải lớn
* Có retry
* Hạn chế mất dữ liệu
* Hỗ trợ mở rộng lên nhiều triệu người dùng
* Tách biệt API và xử lý nền

```
```
