# Phân tích cấu hình HikariCP, Chunking và minh chứng Pipeline ETL

## 1. Giải thích cấu hình `maximum-pool-size`

Trong hệ thống **CRM Ticket Assistant**, ứng dụng Spring Boot sử dụng **HikariCP** để quản lý connection pool khi kết nối PostgreSQL trên Supabase.

Pipeline ETL sau khi đọc và chia nhỏ tài liệu sẽ tạo embedding bằng Ollama `nomic-embed-text`, sau đó sử dụng `VectorStore` để ghi các vector vào Supabase pgvector.

Cấu hình:

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 4
      minimum-idle: 2
      idle-timeout: 30000
      connection-timeout: 20000
```

Trong đó:

```yaml
maximum-pool-size: 4
```

giới hạn tối đa **4 kết nối JDBC đồng thời** từ ứng dụng đến PostgreSQL.

Việc giới hạn connection pool ở mức nhỏ phù hợp với môi trường Supabase Free Tier vì tài nguyên cơ sở dữ liệu và số lượng kết nối đồng thời có giới hạn.

Nếu ứng dụng tạo quá nhiều connection, đặc biệt khi có nhiều request ingestion chạy đồng thời, có thể xảy ra tình trạng cạn connection hoặc request phải chờ connection từ pool.

### Lợi ích của `maximum-pool-size: 4`

Cấu hình này giúp:

* Hạn chế số lượng connection mà ứng dụng chiếm dụng trên Supabase.
* Giảm nguy cơ xảy ra lỗi `too many connections`.
* Tránh việc mỗi request ETL tạo thêm nhiều connection không cần thiết.
* Tiết kiệm tài nguyên trong môi trường Free Tier.
* Vẫn đảm bảo đủ connection cho pipeline ingestion và các request khác ở quy mô nhỏ.

### Các tham số liên quan

#### `minimum-idle: 2`

Duy trì tối thiểu 2 connection nhàn rỗi trong pool để request mới có thể sử dụng nhanh hơn mà không phải tạo connection mới ngay lập tức.

#### `idle-timeout: 30000`

Quy định thời gian connection không hoạt động trước khi có thể được loại bỏ khỏi pool, tương ứng khoảng **30 giây**.

#### `connection-timeout: 20000`

Quy định thời gian tối đa ứng dụng chờ để lấy được connection từ pool. Nếu quá **20 giây** mà không có connection khả dụng, hệ thống sẽ báo lỗi.

### Kết luận về cấu hình Connection Pool

Đối với ứng dụng demo/đồ án sử dụng Supabase Free Tier, cấu hình:

```yaml
maximum-pool-size: 4
minimum-idle: 2
```

là lựa chọn tương đối an toàn vì không mở một connection pool quá lớn khi nhu cầu truy cập của hệ thống còn thấp.

---

# 2. Phân tích tham số `minChunkSizeChars`

Trong `DocumentIngestionService`, pipeline sử dụng `TokenTextSplitter` với cấu hình:

```java
TokenTextSplitter splitter = TokenTextSplitter.builder()
        .withChunkSize(600)
        .withMinChunkSizeChars(120)
        .withMinChunkLengthToEmbed(5)
        .withMaxNumChunks(10000)
        .withKeepSeparator(true)
        .build();
```

Trong đó:

```java
.withMinChunkSizeChars(120)
```

được sử dụng để hạn chế việc tạo ra những vùng văn bản quá ngắn trong quá trình chia tài liệu thành các chunk.

Mục đích là đảm bảo mỗi chunk có đủ lượng nội dung cần thiết để giữ được ngữ cảnh và tạo embedding có ý nghĩa hơn.

Đối với hệ thống RAG, chất lượng chunk có ảnh hưởng trực tiếp đến:

```text
Chunking
   ↓
Embedding
   ↓
Vector Store
   ↓
Semantic Search
   ↓
LLM Context
   ↓
Answer Quality
```

Do đó, việc tránh các chunk quá ngắn giúp cải thiện chất lượng retrieval.

---

## 2.1. Ví dụ chunk quá ngắn

Một chunk chỉ chứa:

```text
Đổi trả sản phẩm.
```

có rất ít thông tin ngữ nghĩa.

Nếu người dùng hỏi:

```text
Khách hàng cần thực hiện những bước nào để đổi trả sản phẩm?
```

thì đoạn văn trên không cung cấp đủ thông tin để hệ thống trả lời chính xác.

---

## 2.2. Ví dụ chunk có đủ ngữ cảnh

Một chunk có thể chứa:

```text
Quy trình đổi trả sản phẩm yêu cầu nhân viên xác minh thông tin
đơn hàng, kiểm tra tình trạng sản phẩm, tạo ticket đổi trả và
thông báo cho khách hàng về thời gian xử lý.
```

Chunk này chứa nhiều thông tin liên quan đến quy trình.

Khi tạo embedding, vector sẽ đại diện tốt hơn cho chủ đề và ngữ nghĩa của nội dung. Từ đó pgvector có khả năng tìm được kết quả phù hợp hơn khi thực hiện similarity search.

---

## 2.3. Tác động của `minChunkSizeChars`

| Giá trị | Tác động                                                                        |
| ------- | ------------------------------------------------------------------------------- |
| Quá nhỏ | Có thể tạo nhiều đoạn rất ngắn, thiếu ngữ cảnh và làm giảm chất lượng retrieval |
| **120** | Cân bằng giữa độ chi tiết và lượng ngữ cảnh trong chunk                         |
| Quá lớn | Có thể giữ quá nhiều nội dung không liên quan trong cùng một chunk              |

Với hệ thống **CRM Ticket Assistant**, giá trị `120` giúp hạn chế những chunk quá nhỏ nhưng vẫn cho phép tài liệu được chia thành các đoạn tương đối chi tiết.

---

# 3. Phân biệt `minChunkSizeChars` và `minChunkLengthToEmbed`

Hai tham số này có vai trò khác nhau và không nên nhầm lẫn.

### `minChunkSizeChars`

```java
.withMinChunkSizeChars(120)
```

Liên quan đến quá trình xác định và xử lý kích thước của chunk trong quá trình splitting.

Mục tiêu chính là hạn chế các đoạn quá ngắn và giúp duy trì ngữ cảnh của nội dung.

### `minChunkLengthToEmbed`

```java
.withMinChunkLengthToEmbed(5)
```

Liên quan đến bước quyết định chunk nào đủ độ dài để được đưa vào quá trình embedding.

Trong project, giá trị:

```java
.withMinChunkLengthToEmbed(5)
```

giúp tránh trường hợp các tài liệu Markdown hoặc các đoạn văn quá ngắn bị loại bỏ hoàn toàn trong quá trình xử lý.

Có thể hiểu đơn giản:

```text
minChunkSizeChars
        ↓
Kiểm soát quá trình chia chunk

minChunkLengthToEmbed
        ↓
Kiểm soát chunk đủ điều kiện để embedding
```

---

# 4. Cấu hình Chunking được sử dụng

Cấu hình hiện tại:

```java
TokenTextSplitter splitter = TokenTextSplitter.builder()
        .withChunkSize(600)
        .withMinChunkSizeChars(120)
        .withMinChunkLengthToEmbed(5)
        .withMaxNumChunks(10000)
        .withKeepSeparator(true)
        .build();
```

### Ý nghĩa các tham số

| Tham số                 | Giá trị | Mục đích                                       |
| ----------------------- | ------: | ---------------------------------------------- |
| `chunkSize`             |   `600` | Giới hạn kích thước chunk theo token           |
| `minChunkSizeChars`     |   `120` | Hạn chế chunk quá ngắn                         |
| `minChunkLengthToEmbed` |     `5` | Ngưỡng tối thiểu để chunk được embedding       |
| `maxNumChunks`          | `10000` | Giới hạn số lượng chunk tối đa                 |
| `keepSeparator`         |  `true` | Giữ lại separator trong quá trình chia văn bản |

Cấu hình này hướng tới việc giữ đủ ngữ cảnh cho tài liệu nghiệp vụ CRM trong khi vẫn kiểm soát số lượng vector được tạo ra.

---

# 5. Minh chứng chạy thực tế

Pipeline đã được chạy thành công với tài liệu:

```text
cskh_quytrinh.md
```

và category:

```text
cskh
```

Console ghi nhận:

```text
2026-08-22T03:18:50.400+07:00  INFO 20240 --- [crm] [nio-8080-exec-2] c.r.c.service.DocumentIngestionService   : Starting document ingestion. file=cskh_quytrinh.md, category=cskh

2026-08-22T03:18:50.416+07:00  INFO 20240 --- [crm] [nio-8080-exec-2] c.r.c.service.DocumentIngestionService   : Markdown document loaded successfully. documents=4

2026-08-22T03:18:50.486+07:00  INFO 20240 --- [crm] [nio-8080-exec-2] c.r.c.service.DocumentIngestionService   : Document splitting completed. chunks=4

2026-08-22T03:18:53.014+07:00  INFO 20240 --- [crm] [nio-8080-exec-2] c.r.c.service.DocumentIngestionService   : Document ingestion completed successfully. file=cskh_quytrinh.md, category=cskh, chunks=4
```

---

# 6. Phân tích minh chứng thực tế

## Bước 1 – Bắt đầu ETL

Log:

```text
Starting document ingestion.
file=cskh_quytrinh.md, category=cskh
```

Cho thấy service đã nhận đúng tài liệu:

```text
cskh_quytrinh.md
```

và metadata:

```text
category = cskh
```

Điều này xác nhận pipeline bắt đầu xử lý đúng input.

---

## Bước 2 – Đọc Markdown

Log:

```text
Markdown document loaded successfully. documents=4
```

Cho thấy `MarkdownDocumentReader` đã đọc thành công tài liệu và tạo ra **4 Document**.

---

## Bước 3 – Thực hiện Chunking

Log:

```text
Document splitting completed. chunks=4
```

Cho thấy `TokenTextSplitter` đã xử lý thành công dữ liệu đầu vào và tạo ra **4 chunk**.

Quá trình này chuẩn bị dữ liệu để thực hiện embedding và lưu trữ vào vector database.

---

## Bước 4 – Hoàn thành Ingestion

Log:

```text
Document ingestion completed successfully.
file=cskh_quytrinh.md, category=cskh, chunks=4
```

Cho thấy pipeline hoàn thành mà không phát sinh exception.

Các chunk sau đó được truyền vào:

```java
vectorStore.add(chunks);
```

để Spring AI thực hiện quá trình embedding thông qua Ollama và lưu vector vào Supabase pgvector.

---

# 7. Tổng kết Pipeline ETL

Luồng xử lý thực tế có thể mô tả như sau:

```text
cskh_quytrinh.md
       |
       v
MarkdownDocumentReader
       |
       v
4 Documents
       |
       v
TokenTextSplitter
       |
       v
4 Chunks
       |
       v
Ollama nomic-embed-text
       |
       v
Embedding Vectors
       |
       v
VectorStore
       |
       v
Supabase PostgreSQL
+ pgvector
```

Log thực tế chứng minh các bước chính của pipeline đã được thực hiện thành công:

**Đọc Markdown → Chia chunk → Tạo embedding → Gửi dữ liệu vào VectorStore → Lưu vào Supabase pgvector.**

Kết quả cuối cùng ghi nhận:

```text
documents = 4
chunks = 4
```

và pipeline hoàn thành với trạng thái:

```text
Document ingestion completed successfully
```

---
