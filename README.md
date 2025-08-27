# High-performance-data-processing-system
Hệ thống xử lý dữ liệu hiệu suất cao lên đến 1 tỷ bản ghi mỗi giờ sử dụng kafka và spark.

## Kiến trúc hệ thống
![Sơ đồ kiến trúc hệ thống](./img/system_architecture.png)
### 1. Kafka
Trong hệ thống, kiến trúc Kraft (Kafka Raft) được áp dụng. 
Kiến trúc này loại bỏ Zookeeper truyền thống và sử dụng giao thức Raft để đạt được sự đồng thuận trong cụm.
Trong Raft, một nhóm các node được gọi là "quorum" làm việc cùng nhau để bầu chọn một leader duy nhất và duy trì trạng thái nhất quán.

**Lợi ích**

- Tính sẵn sàng cao: Với nhiều controller, nếu leader hiện tại bị lỗi, các node còn lại trong quorum (followers) sẽ tự động bầu chọn leader mới nhanh chóng. Điều này đảm bảo rằng cụm Kafka luôn có bộ não hoạt động để điều phối các broker và xử lý các sự kiện bất ngờ.
- Khả năng chịu lỗi: Một quorum gồm N node có thể chịu lỗi của (N-1)/2 node mà vẫn duy trì được sự đồng thuận.
- Đồng thuận: Mọi thay đổi về metadata chỉ được thực hiện khi đa số các controller trong quorum đồng ý. Điều này ngăn chặn dữ liệu không nhất quán.

**Controllers** thực hiện các nhiệm vụ quản trị và điều phối gồm:
1. Quản lý metadata: Topic và Partitions, Replica Assignment, Leadership Election
2. Xử lý thay đổi trạng thái Broker: Nếu broker bị chết là leader của một phân vùng nào đó, controller sẽ ngay lập tức bầu chọn một leader mới từ danh sách ISR của pphaan vùng đó và gửi lệnh cập nhật cho các broker liên quan.
3. Thực thi các lệnh quản trị từ người dùng như yêu cầu tạo, xóa hay tăng số lượng phân vùng. Sau khi hoàn thành, nó thông báo cho tất cả các broker để chúng cập nhật metadata nội bộ của mình.

**Kafka Brokers** chịu trách nhiệm về việc lưu trữ và xử lý dữ liệu gồm:
1. Lưu trữ dữ liệu: Mỗi broker lưu trữ một tập hợp các phân vùng (partition replicas). Ghi dữ liệu từ producer và lưu trữ trên ổ đĩa.
2. Phục vụ yêu cầu từ client: Producer, Consumer
3. Đồng bộ hóa Replicas: Mỗi broker duy trì một bản sao của các phân vùng mà nó được chỉ định. Broker leader cho một phân vùng sẽ đồng bộ hóa dữ liệu với các broker follower (đang lưu giữ các bản sao khác). Broker follower liên tục yêu cầu dữ liệu mới nhất từ broker leader để đảm bảo chúng luôn đồng bộ.
4. Hỗ trợ Controller: mỗi broker phải kết nối với controller để nhận các cập nhật metadata. Khi controller gửi lệnh "LeaderAndIsr" mới, broker sẽ cập nhật vai trò của nó (leader hay follower) cho các phân vùng tương ứng. Nếu một broker nhận thấy nó đang giữ bản sao của một phân vùng mà leader của nó đã bị chết, nó sẽ chờ controller bầu chọn leader mới thay vì tự hành động.

*note*: 
- **Topic** (Chủ đề): Là một danh mục hoặc luồng dữ liệu logic.
- **Partition** (Phân vùng): Mỗi topic được chia thành nhiều partition. Mỗi partition là một luồng dữ liệu có thứ tự riêng. Việc chia nhỏ topic thành nhiều partition cho phép dữ liệu được lưu trữ trên nhiều broker khác nhau.
- **Replica** (Bản sao): Mỗi partition có thể có nhiều bản sao (replica). Các bản sao này được lưu trữ trên các broker khác nhau để đảm bảo tính sẵn sàng cao.
-- Leader Replica: Một trong các bản sao được bầu chọn làm leader. Leader này chịu trách nhiệm xử lý tất cả các yêu cầu ghi (write) và đọc (read) từ client (producer và consumer).
-- Follower Replica: Các bản sao còn lại chỉ có nhiệm vụ sao chép (replicate) dữ liệu từ leader để luôn đồng bộ. Nếu leader bị lỗi, một trong các follower sẽ được bầu làm leader mới.

**Hoạt động**

Chương trình tạo nhiều luồng (threads), mỗi luồng đóng vai trò là các producer độc lập. Mỗi producer liên tục tạo các record giao dịch ngẫu nhiên và gửi nó tới kafka.
Trong lệnh producer.produce(), record được gửi với key. Kafka sử dụng key này để quyết định record được lưu trữ ở partition nào.

Sau khi xác định được phân vùng, producer sẽ gửi record tới *broker leader* của phân vùng đó. Sau khi nhận dữ liệu, *broker leader* sẽ gửi xác nhận về cho producer.
Sau khi thành công, broker leader sẽ đồng bộ hóa với followers.

### 2. Spark

Trong hệ thống, kiến trúc của cụm spark tuân theo mô hình master-worker.

**Master** quản lý tài nguyên và lập kế hoạch các tác vụ. Nó liên tục theo dõi các worker có sẵn và giao các taske cho chúng thực hiện.

**Worker** thực hiện các tác vụ tính toán. Mỗi worker là một container chạy executor để xử lý task. Worker liên tục liên lạc với Master để báo cáo trạng thái tài nguyên và sẵn sàng nhận task.

**Hoạt động**
Spark Master yêu cầu các worker kết nối đến các broker kafka và đọc dữ liệu từ topic "financial_transactions". Các worker sẽ đọc dữ liệu từ topic này một cách song song.
Các worker sẽ xử lý dữ liệu và ghi lên topic kafka mới.

## Ước tính dung lượng dữ liệu
**Cấu trúc 1 record (bản ghi)**
```
transactionId=str(uuid.uuid4()),                                                //36 bytes
userId=f"user_{random.randint(1, 100)}",                                        //8 bytes
amount = round(random.uniform(50000, 150000), 2),                               //8 bytes
transactionTime = int(time.time()),                                             //10 bytes
merchantId = random.choice(['merchant_1', 'merchant_2', 'merchant_3']),         //12 bytes
transactionType = random.choice(['purchase', 'refund']),                        //8 bytes
location = f'location_{random.randint(1, 50)}',                                 //12 bytes
paymentMethod = random.choice(['credit_card', 'paypal', 'bank_transfer']),      //12 bytes
isInternational = random.choice(['True', 'False']),                             //5 bytes
currency = random.choice(['USD', 'EUR', 'GBP'])                                 //3 bytes
// --> 36+8+8+10+12+8+12+12+5+3=114 ~ 120 bytes
```
1 record ước tính 120 bytes

- Dung lượng thô mỗi giờ: 1 000 000 000 * 120 = 120 000 000 000 byte = 120 GB/h
- Số bản sao: Replication_factor = 3
- Nén: compression.type = 'gzip'

--> dung lượng thực tế = (120 / 5)*3 = 72 GB/h (= 1,7 TB/day = 630,7 TB/year)