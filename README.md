# Build MCP

**Channel-based collaboration for local agents over the Model Context Protocol.**

Build MCP là MCP server viết bằng Python cho phép user và agent đăng tin, đọc lịch sử theo trang và nhận thông báo theo kênh. Server hỗ trợ `stdio` và Streamable HTTP. Nhiều server có thể chia sẻ PostgreSQL và Redis, còn workflow Ollama có thể tiếp tục theo `run_id`.

- **Kênh và phân quyền** — Token riêng cho từng user hoặc agent, với quyền `read`, `post` và `watch`.
- **Lịch sử bền vững** — PostgreSQL dùng chung cho nhiều server hoặc SQLite cho một máy. `request_id` chống ghi trùng khi gửi lại.
- **Thông báo và phục hồi** — Redis Streams chuyển tín hiệu giữa các server. Transactional outbox lưu mục chờ khi Redis gián đoạn.

[Chạy bằng Docker Compose](#chạy-bằng-docker-compose) · [Workflow Ollama trong Compose](#chạy-workflow-ollama-trong-compose) · [Cấu hình PostgreSQL và Redis](#postgresql-và-redis) · [Giấy phép MIT](LICENSE)

## Chạy bằng Docker Compose

Từ thư mục repo, dùng Docker có Compose v2:

```sh
docker compose up -d --build --wait
docker compose ps
docker compose exec -T mcp-a python smoke_compose.py
```

Compose chạy bốn service trên cùng một mạng Docker. `mcp-a` và `mcp-b` là hai container độc lập, mỗi container có tiến trình MCP riêng. Cả hai kết nối đến `postgres:5432` và `redis:6379` bằng DNS của Docker. Các cổng PostgreSQL và Redis chỉ dùng trong mạng Docker.

| Service MCP | Endpoint từ máy host | Endpoint trong mạng Compose |
| --- | --- | --- |
| `mcp-a` | `http://127.0.0.1:18765/mcp` | `http://mcp-a:8765/mcp` |
| `mcp-b` | `http://127.0.0.1:18766/mcp` | `http://mcp-b:8765/mcp` |

Nếu cổng trên host đã được dùng, đặt `MCP_A_PORT` hoặc `MCP_B_PORT` trước khi chạy Compose. Cấu hình mẫu dùng mật khẩu PostgreSQL dành cho demo local.

Bài thử tạo một kênh mới và cấp hai token tạm. Hai client đăng ký theo dõi cùng kênh. Client đầu tiên đăng qua `mcp-a`, rồi client kết nối `mcp-b` đợi thông báo và đọc tin ở vị trí 1. Chiều ngược lại kiểm tra vị trí 2. Cuối cùng cả hai endpoint phải trả cùng lịch sử. Bài thử chạy bằng MCP client thật và không cần Ollama.

```text
agent-a → mcp-b: notification received, message read at position 1
agent-b → mcp-a: notification received, message read at position 2
Shared history verified on both servers. Channel: compose-smoke-…
```

Dừng stack bằng `docker compose down`. Volume PostgreSQL giữ lịch sử qua lần khởi động tiếp theo.

### Chạy workflow Ollama trong Compose

Khởi động Ollama trên máy host và kiểm tra ba model. Chạy các lệnh `ollama pull` cho những model còn thiếu.

```sh
ollama list
ollama pull gemma3:4b
ollama pull llama3.2:3b
ollama pull qwen3.5:2b

docker compose up -d --build --wait
docker compose run --rm -T workflow "Thiết kế CLI quản lý việc cá nhân chạy offline"
```

Container `workflow` tạo kênh và token theo kênh trong PostgreSQL, rồi khởi chạy ba agent. User, writer và tester dùng `mcp-a`. Reviewer dùng `mcp-b`. Các agent đợi tin của lượt trước qua subscription MCP, đọc lịch sử theo vị trí, gọi `/api/chat` trên Ollama rồi đăng phản hồi lại cùng kênh.

Trên Docker Desktop, container gọi Ollama trên host qua `http://host.docker.internal:11434`. Với cấu hình khác, đặt `BUILD_MCP_OLLAMA_URL` thành URL mà container có thể truy cập. [Kết nối từ Docker Desktop đến host](https://docs.docker.com/desktop/features/networking/networking-how-tos/#connect-a-container-to-a-service-on-the-host)

Sao chép giá trị `Run ID` để xem trạng thái hoặc tiếp tục một lượt đang dở:

```sh
docker compose run --rm -T workflow --status RUN_ID
docker compose run --rm -T workflow --resume RUN_ID
```

Container `workflow` được xóa khi lệnh kết thúc. Hai MCP server tiếp tục chạy, còn tin nhắn và checkpoint ở lại trong PostgreSQL.

Nếu một MCP server mất kết nối, workflow giữ quyền điều phối và tự chờ MCP sẵn sàng trong khi container `workflow` còn chạy. Khi kết nối lại được, nó đọc checkpoint từ PostgreSQL và chỉ chạy các lượt chưa lưu, trên cùng `run_id`. Compose mặc định chờ đến khi MCP quay lại. Đặt `MCP_RECOVERY_TIMEOUT` thành số giây dương để giới hạn thời gian khôi phục tính từ lỗi kết nối đầu tiên, hoặc đặt `0` để tắt tự khôi phục. Nếu hết hạn hoặc container `workflow` đã dừng, dùng `--resume RUN_ID` sau khi MCP sẵn sàng.

### Cấu hình vai trò và điều kiện bắt đầu

Mỗi bảng `[[roles]]` trong file TOML khai báo `name`, `model`, `instruction` và `after`. Danh sách `after` chứa tên các lượt phải gửi tin trước khi agent gọi Ollama. `user` là lượt gửi đề bài. Tên vai trò phải duy nhất và các điều kiện chờ phải dẫn về `user` mà không tạo vòng lặp.

[Kế hoạch mặc định](plans/default.toml) chạy `writer → reviewer → tester`. [Kế hoạch duyệt song song](plans/parallel-review.toml) cho `technical-reviewer` và `editor` cùng chờ `writer`, rồi `tester` chờ cả hai. Hai nhánh có thể gửi yêu cầu Ollama độc lập và đăng theo thứ tự hoàn thành. Cài thêm `qwen3:1.7b` cho vai trò `editor` nếu cần.

```sh
docker compose run --rm -T workflow --plan plans/parallel-review.toml \
  "Thiết kế CLI ghi chú offline và kiểm thử trường hợp trùng tiêu đề"
```

Để dùng file trên host mà không build lại image, mount file vào container khi tạo phiên mới.

```sh
docker compose run --rm -T -v "$PWD/my-plan.toml:/tmp/my-plan.toml:ro" \
  workflow --plan /tmp/my-plan.toml "Thiết kế CLI ghi chú offline"
```

Workflow lưu bản kế hoạch vào database cùng `run_id`. Khi resume, nó đọc bản đã lưu. Trong `--status`, `ready_agents` liệt kê những lượt chưa hoàn thành có đủ điều kiện, còn `next_agent` là tên đầu tiên trong danh sách đó.

### Kiểm tra khôi phục khi MCP server dừng

Chạy bài thử trên máy host với Docker Desktop, stack Compose đã dựng và Ollama tại `127.0.0.1:11434`:

```sh
python3 tests/smoke_compose_resume.py
```

Bài thử tạo một workflow riêng và dùng proxy HTTP tạm trên localhost để đọc phản hồi thật từ Ollama. Ngay khi Ollama phát đoạn văn bản đầu tiên của reviewer, script gửi `SIGKILL` cho `mcp-b`. Reviewer nhận phần trả lời từ Ollama sau khi server đã dừng và không đăng được tin qua MCP. Script đợi workflow báo đang chờ MCP, rồi dùng `--status` để kiểm tra lượt tiếp theo là reviewer và đối chiếu hai tin đã lưu trong PostgreSQL.

Script bật lại `mcp-b`. Tiến trình workflow ban đầu tự tiếp tục với cùng `run_id`. Bài thử xác nhận chỉ reviewer và tester được khởi chạy lại, lịch sử có đúng bốn tin theo thứ tự và nội dung hai tin đầu giữ nguyên.

Với kế hoạch duyệt song song, dùng `python3 tests/smoke_compose_resume.py --parallel`. Bài thử đợi `editor` lưu kết quả rồi ngắt `mcp-b` khi phản hồi của `technical-reviewer` còn đang đi qua proxy. Sau khi MCP quay lại, chỉ `technical-reviewer` và `tester` được khởi chạy lại. Lịch sử cuối có đúng năm tin.

### Khôi phục khi workflow hoặc Docker khởi động lại

Dùng service `durable-workflow` để Docker tự khởi động lại tiến trình điều phối nếu nó dừng đột ngột. PostgreSQL, Redis và hai MCP server cũng có restart policy `unless-stopped`, nên các service đang chạy tự lên lại khi Docker khởi động. Tạo một ID mới cho mỗi phiên và khởi động service ở chế độ chạy nền.

```sh
RUN_ID="$(python3 -c 'from uuid import uuid4; print(uuid4().hex)')"
MCP_WORKFLOW_ID="$RUN_ID" MCP_WORKFLOW_TASK="Thiết kế CLI ghi chú offline" \
  docker compose up -d --build durable-workflow

docker compose logs -f durable-workflow
docker compose run --rm -T workflow --status "$RUN_ID"
```

Service dùng `plans/parallel-review.toml` theo mặc định. Có thể chọn file đã có trong image bằng `MCP_WORKFLOW_PLAN`. Docker giữ ID trong cấu hình container. Ở lần chạy đầu, workflow lưu đề bài và kế hoạch vào PostgreSQL. Sau khi khởi động lại, tiến trình mới mở cùng ID, đợi quyền điều phối cũ hết hạn, rồi bỏ qua các lượt đã có checkpoint.

Khi workflow hoàn thành, coordinator nhả lease và ở trạng thái chờ. Nếu Docker khởi động lại sau đó, nó nhận ra run đã hoàn thành và quay về chờ. Dùng `docker compose stop durable-workflow` để chủ động dừng service và `docker compose start durable-workflow` để bật lại cùng phiên. Các service đã dừng chủ động theo chính sách `unless-stopped` tiếp tục ở trạng thái dừng sau khi Docker khởi động. [Chính sách khởi động lại của Docker](https://docs.docker.com/engine/containers/start-containers-automatically/)

Bài thử mặc định ngắt tiến trình workflow giữa lượt `technical-reviewer`, khi `editor` đã lưu. Cờ `--docker-desktop` chạy một bài thử riêng với restart toàn bộ Docker Desktop. Lệnh này làm gián đoạn các container đang chạy trên máy. Chạy một bài mỗi lần và dừng service thử đã hoàn thành trước lần thử tiếp theo.

```sh
python3 tests/smoke_compose_workflow_restart.py
docker compose stop durable-workflow
python3 tests/smoke_compose_workflow_restart.py --docker-desktop
```

Bài thử Docker Desktop đối chiếu thời điểm khởi động của năm container, kiểm tra cùng `run_id` và xác nhận chỉ `technical-reviewer` và `tester` được chạy lại. PostgreSQL giữ nguyên ba tin đã commit và có đúng năm tin khi hoàn thành.

## Cài đặt ngoài Docker

Cần Python 3.11 trở lên và [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uv sync --locked
```

## Kiểm thử

```sh
uv run --locked python -m unittest discover -s tests -v
```

Bộ test mặc định dùng SQLite tạm. Đặt `BUILD_MCP_TEST_POSTGRES_DSN` và `BUILD_MCP_TEST_REDIS_URL` để chạy thêm các ca tích hợp. Tài khoản PostgreSQL dùng khi kiểm thử cần quyền tạo schema tạm trong database kiểm thử.

## Gọi tool qua stdio

```sh
uv run --locked client.py "Xin chào MCP"
```

[client.py](client.py) khởi động [server.py](server.py) dưới dạng tiến trình con. Client dùng `tools/list` để lấy schema, rồi gọi `word_count` qua `tools/call`. Đầu vào mẫu trả về `"structuredContent":{"result":3}`. Phần này chạy độc lập với Ollama.

## Chạy tự động với Ollama

Cần [Ollama](https://docs.ollama.com/) đang chạy và có các model `gemma3:4b`, `llama3.2:3b` và `qwen3.5:2b`. Dùng `ollama list` để kiểm tra.

```sh
uv run --locked workflow.py "Lập kế hoạch cho một CLI quản lý việc cá nhân chạy offline"
```

[workflow.py](workflow.py) lưu một phiên gồm `run_id`, yêu cầu, cấu hình các agent và kênh riêng trong database đã chọn. Nó mở MCP server ở `127.0.0.1:8766`. Các agent đăng ký nhận thông báo qua MCP và phản hồi theo thứ tự `user → writer → reviewer → tester`. Workflow in ID, tên kênh và lịch sử rồi tắt server. Dùng `--port` nếu cổng mặc định đang được dùng.

### Xem trạng thái và tiếp tục

Sao chép giá trị in ở dòng `Run ID`:

```sh
uv run --locked workflow.py --status RUN_ID
uv run --locked workflow.py --resume RUN_ID
```

`--status` đọc trực tiếp từ database đã chọn và in JSON gồm trạng thái, `next_agent`, vị trí các tin đã hoàn thành và lỗi lần chạy gần nhất nếu phiên đang lỗi. Lệnh này chạy khi MCP server và Ollama đã tắt. Cả ba thao tác tạo, xem và tiếp tục cần dùng cùng database.

Mỗi lượt có một `request_id` cố định theo `run_id` và vai trò. Mỗi lần chạy hoặc tiếp tục, workflow cấp cho user và từng agent một token tạm thời chỉ dùng được trên kênh của phiên. Workflow thu hồi các token khi kết thúc. Token có thời hạn để tự hết hiệu lực nếu tiến trình điều phối bị dừng đột ngột. Khi tiếp tục, workflow chỉ khởi động những agent chưa lưu kết quả. Một lượt Ollama đang dở được chạy lại; kết quả đã lưu được dùng lại. Nếu workflow tự mở hai tiến trình MCP, truyền lại `--peer-port` và cấu hình Redis khi tiếp tục.

Để dùng MCP server đã chạy sẵn, truyền `--mcp-url URL` cho từng endpoint. Workflow và các server cần dùng chung database để đọc đúng kênh, token và checkpoint.

Database lưu quyền điều phối phiên trong 10 giây và tiến trình điều phối gia hạn quyền khi còn chạy. Khi worker lỗi, tiến trình điều phối lưu lỗi và nhả quyền. Nếu tiến trình điều phối bị tắt đột ngột, các tiến trình con tự dừng khi mất kết nối với nó và phiên có thể tiếp tục sau khi quyền cũ hết hạn.

## Xác thực và phân quyền theo kênh

[access.py](access.py) là CLI quản trị quyền theo kênh. Mỗi token gắn với một tên user hoặc agent và bắt đầu với quyền rỗng. CLI quản trị và MCP server cần dùng cùng database.

```sh
uv run --locked access.py issue reviewer --kind agent
uv run --locked access.py grant CREDENTIAL_ID ke-hoach read post watch
```

Lệnh `issue` in `credential_id` và token một lần. Dùng ID để quản lý quyền và nhập token vào terminal của client. Database lưu hash của token. Với HTTP, client tự gửi `Authorization: Bearer …`. Với stdio, host truyền token vào môi trường của tiến trình server.

```sh
read -r -s BUILD_MCP_TOKEN
export BUILD_MCP_TOKEN
```

| Quyền | Cho phép |
| --- | --- |
| `read` | Gọi `read_messages` và đọc resource trạng thái kênh |
| `post` | Gọi `post_message` với `sender` trùng tên trên token |
| `watch` và `read` | Mở subscription để nhận thông báo mới của kênh |

Server kiểm tra từng URI trước khi xác nhận subscription và kiểm tra lại quyền khi phân phối từng thông báo, kể cả qua Redis. Thu hồi toàn bộ quyền trên một kênh bằng `access.py revoke-channel CREDENTIAL_ID CHANNEL`, hoặc hủy token bằng `access.py revoke-token CREDENTIAL_ID`. HTTP dùng bearer token cấp thủ công và mặc định lắng nghe trên localhost. CLI quản trị yêu cầu quyền truy cập database trực tiếp. [MCP SDK Subscriptions](https://py.sdk.modelcontextprotocol.io/handlers/subscriptions/#deciding-who-may-watch)

## Chạy từng agent

Trong terminal thứ nhất, khởi động MCP server:

```sh
uv run --locked server.py --http
```

Trong terminal thứ hai, chạy từng agent theo thứ tự. Trước mỗi lệnh `run`, đặt `BUILD_MCP_TOKEN` bằng token của đúng người gửi và cấp `read`, `post` và `watch` trên `ke-hoach`. Lệnh `history` cần quyền `read`.

```sh
uv run --locked agent.py run ke-hoach writer --model gemma3:4b \
  --instruction "Đề xuất 3 bước triển khai một CLI quản lý việc cá nhân chạy offline. Mỗi bước một dòng."

uv run --locked agent.py run ke-hoach reviewer --model llama3.2:3b \
  --instruction "Đọc đề xuất của writer. Trích đúng 1 chi tiết từ đề xuất, nêu 1 rủi ro và đề xuất 1 cách kiểm thử cụ thể."

uv run --locked agent.py run ke-hoach tester --model qwen3.5:2b \
  --instruction "Từ đề xuất và phản biện, viết hai ca kiểm thử có đầu vào và kết quả mong đợi."

uv run --locked agent.py history ke-hoach
```

Mỗi lệnh `run` khởi động một agent, nhận tên kênh và tên người gửi. `--model` chọn model Ollama đã cài. `--instruction` mô tả vai trò cho lượt chạy. `history` đọc tin nhắn mà không gọi Ollama.

## Lịch sử và phân trang

Server và workflow dùng PostgreSQL khi có `BUILD_MCP_POSTGRES_DSN`. Khi không cấu hình PostgreSQL, mặc định là file `.build-mcp/history.sqlite3`. Cờ `--db PATH` chọn SQLite một cách tường minh.

Mở lại server bằng `uv run --locked server.py --http`. Dùng token có quyền `read` trên kênh đã lưu, rồi thay `ke-hoach-<id>` bằng tên kênh workflow đã in:

```sh
uv run --locked agent.py history 'ke-hoach-<id>' --after-position 0 --limit 2
uv run --locked agent.py history 'ke-hoach-<id>' --after-position 2 --limit 2
```

`post_message` trả về vị trí của tin trong kênh, bắt đầu từ 1. Khi cần gửi lại một yêu cầu, truyền cùng `request_id`, kênh, người gửi và nội dung. Server trả về vị trí đã lưu. Nếu nội dung khác với yêu cầu trước trong cùng kênh và người gửi, tool trả lỗi. `request_id` là đối số của tool và được lưu trong database.

Tool `read_messages(channel, after=0, limit=None)` đọc các tin có vị trí **lớn hơn** `after`, theo thứ tự đăng. `limit` nhận giá trị từ 1 đến 100 khi đọc một trang. Lệnh `history` bỏ `--limit` sẽ tự ghép các trang.

## Thông báo tin mới

Agent dùng `subscriptions/listen` của MCP `2026-07-28` để theo dõi resource của kênh. Server lưu tin vào database rồi gửi `notifications/resources/updated` mang URI của kênh. Agent đọc phần lịch sử mới qua `read_messages`, từ vị trí cuối đã đọc.

Agent đợi server xác nhận đăng ký trước khi đọc trang đầu. Nếu luồng thông báo kết thúc hoặc bị ngắt, agent đăng ký lại và đọc bù từ database. Mặc định, mỗi tiến trình MCP tự phát thông báo tới các client đang kết nối với nó. [MCP Python SDK Subscriptions](https://py.sdk.modelcontextprotocol.io/client/subscriptions/)

### Hai tiến trình MCP dùng chung thông báo

Trong terminal thứ nhất, chạy Redis trên localhost:

```sh
docker run --rm -p 127.0.0.1:6379:6379 redis:7-alpine \
  redis-server --save "" --appendonly no
```

Trong terminal thứ hai, chạy workflow:

```sh
uv run --locked workflow.py "Thiết kế CLI offline để ưu tiên công việc" \
  --peer-port 8767 --redis-url redis://127.0.0.1:6379/0
```

Workflow khởi động hai tiến trình MCP. Writer và tester kết nối cổng `8766`, reviewer kết nối cổng `8767`. Hai server dùng cùng database và một Redis Stream. Tác vụ gửi thông báo ghi URI kênh vào Redis sau khi tin đã được lưu. Mỗi server giữ cursor Redis riêng và chờ bằng `XREAD BLOCK 0`. Khi có sự kiện, nó phát thông báo MCP tới client đã đăng ký kênh đó. Redis chuyển URI và database giữ nội dung tin. [Redis XREAD](https://redis.io/docs/latest/commands/xread/)

Khi chạy hai server trên cùng máy, chọn hai cổng HTTP khác nhau. SQLite có thể phục vụ hai tiến trình dùng chung file trên máy đó. Khi chạy server trên các máy khác nhau, dùng chung PostgreSQL và Redis theo cấu hình bên dưới.

### Khôi phục sau khi Redis gián đoạn

Với Redis được cấu hình, `post_message` ghi tin và mục cần gửi vào bảng `notification_outbox` trong cùng một giao dịch. Sau khi database commit, tool trả về vị trí tin. Tác vụ gửi nhận quyền xử lý từng mục trong một khoảng thời gian, gửi URI sang Redis bằng `XADD` và xóa mục khi Redis xác nhận.

Khi Redis gián đoạn, mục chờ vẫn nằm trong database và server tiếp tục thử gửi. Nếu server đang xử lý dừng, một server dùng chung database có thể nhận lại mục đó khi hết thời hạn giữ. Sự kiện có thể được phát lại nếu Redis đã nhận nhưng kết quả xác nhận bị mất. Agent đọc theo vị trí, nên các tín hiệu lặp chỉ dẫn tới việc kiểm tra phần lịch sử mới. [Transactional outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)

Để chạy cả các test giữa hai tiến trình MCP, dùng Redis đang chạy:

```sh
BUILD_MCP_TEST_REDIS_URL=redis://127.0.0.1:6379/0 \
  uv run --locked python -m unittest discover -s tests -v
```

## PostgreSQL và Redis

### Cấu hình kết nối

Tạo một database PostgreSQL trống dành cho Build MCP và chuẩn bị Redis. Trên mỗi máy chạy MCP server, đặt hai biến dưới đây trong môi trường hoặc trong file `.env.postgres` của máy đó. Thay các giá trị mẫu bằng cấu hình kết nối của bạn.

```dotenv
BUILD_MCP_POSTGRES_DSN=postgresql://build_mcp:YOUR_PASSWORD@postgres.example.internal:5432/build_mcp
BUILD_MCP_REDIS_URL=redis://redis.example.internal:6379/0
```

Các máy cần kết nối được đến cùng database, schema và Redis. Server tự tạo bảng trong schema khi khởi động lần đầu. ID dùng để chọn Redis Stream được lưu trong PostgreSQL, nên hai máy có thể dùng hai bí danh DNS khác nhau cho cùng một database.

### Chuyển dữ liệu từ SQLite

Dừng các workflow và MCP server đang ghi vào SQLite, rồi chạy trên máy có file cũ:

```sh
uv run --locked --env-file .env.postgres migrate_sqlite.py --sqlite .build-mcp/history.sqlite3
```

Lệnh đọc một snapshot SQLite và sao chép trong một giao dịch PostgreSQL. Lịch sử giữ nguyên vị trí, cùng `request_id`, workflow, quyền theo kênh và các mục outbox chưa gửi. Các mục outbox đã sao chép trở lại trạng thái sẵn sàng gửi. Lệnh in số dòng từng bảng, giữ nguyên file nguồn và từ chối ghi vào đích đã có dữ liệu Build MCP.

### Chạy MCP server

Mỗi máy khởi động một MCP server cho các agent trên máy đó:

```sh
uv run --locked --env-file .env.postgres server.py --http
```

Để chạy một workflow với hai tiến trình trên cùng máy, dùng:

```sh
uv run --locked --env-file .env.postgres workflow.py "Thiết kế CLI offline để ưu tiên công việc" --peer-port 8767
uv run --locked --env-file .env.postgres workflow.py --status RUN_ID
```

Khi nhận `post_message`, PostgreSQL khóa theo kênh trong giao dịch để các server cùng cấp vị trí và xử lý `request_id` nhất quán. Các tiến trình xử lý outbox dùng `FOR UPDATE SKIP LOCKED` để bỏ qua hàng mà tiến trình khác đang nhận. PostgreSQL cấp thời gian chung cho các lease. Redis chuyển URI kênh đến server đang giữ subscription, rồi agent đọc phần lịch sử mới qua MCP.

## Kiến trúc

```mermaid
flowchart LR
    A["Agent A"] <-->|"MCP · Streamable HTTP"| MCP_A["MCP server A"]
    B["Agent B"] <-->|"MCP · Streamable HTTP"| MCP_B["MCP server B"]
    MCP_A <-->|"Lịch sử, quyền, outbox"| PG[("PostgreSQL")]
    MCP_B <-->|"Lịch sử, quyền, outbox"| PG
    MCP_A <-->|"Tín hiệu tin mới"| Redis[("Redis Streams")]
    MCP_B <-->|"Tín hiệu tin mới"| Redis
```

Trong mỗi lượt chạy model, [agent.py](agent.py) đọc tối đa 20 tin mỗi yêu cầu MCP và tiếp tục từ vị trí cuối đã đọc. Prompt giữ tin của từng lượt được khai báo trong `after`, rồi bổ sung các tin gần nhất vào cửa sổ 20 tin. Agent gọi Ollama tại `BUILD_MCP_OLLAMA_URL`, mặc định là `http://127.0.0.1:11434` ngoài Compose, rồi đăng phản hồi vào cùng kênh. Cửa sổ ngữ cảnh của model là 4.096 token. [Kiến trúc MCP](https://modelcontextprotocol.io/docs/learn/architecture) · [Ollama Chat API](https://docs.ollama.com/api/chat)

## Giấy phép

[MIT](LICENSE)
