# Build MCP

MCP server bằng Python với hai transport. Client có thể gọi tool qua `stdio`. Nhiều agent chạy với Ollama có thể đọc và đăng tin nhắn qua cùng một server Streamable HTTP.

## Cài đặt

Cần Python 3.11 trở lên và [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uv sync --locked
```

## Kiểm thử

```sh
uv run --locked python -m unittest discover -s tests -v
```

Các test mở server thật qua `stdio` và Streamable HTTP với file SQLite tạm. Bộ test kiểm tra hợp đồng tool, lịch sử, phân trang, phục hồi hàng đợi thông báo và phân quyền theo kênh.

## Gọi tool qua stdio

```sh
uv run --locked client.py "Xin chào MCP"
```

[client.py](client.py) khởi động [server.py](server.py) dưới dạng tiến trình con. Client dùng `tools/list` để lấy schema, rồi gọi `word_count` qua `tools/call`. Đầu vào mẫu trả về `"structuredContent":{"result":3}`. Phần này chạy độc lập với Ollama.

## Chạy tự động

Cần [Ollama](https://docs.ollama.com/) đang chạy và có các model `gemma3:4b`, `llama3.2:3b` và `qwen3.5:2b`. Dùng `ollama list` để kiểm tra.

```sh
uv run --locked workflow.py "Lập kế hoạch cho một CLI quản lý việc cá nhân chạy offline"
```

[workflow.py](workflow.py) lưu một phiên gồm `run_id`, yêu cầu, cấu hình các agent và kênh riêng trong SQLite. Nó mở MCP server ở `127.0.0.1:8766`. Các agent đăng ký nhận thông báo qua MCP và phản hồi theo thứ tự `user → writer → reviewer → tester`. Workflow in ID, tên kênh và lịch sử rồi tắt server. Dùng `--port` nếu cổng mặc định đang được dùng.

### Xem trạng thái và tiếp tục

Sao chép giá trị in ở dòng `Run ID`:

```sh
uv run --locked workflow.py --status RUN_ID
uv run --locked workflow.py --resume RUN_ID
```

`--status` đọc SQLite trực tiếp và in JSON gồm trạng thái, `next_agent`, vị trí các tin đã hoàn thành và lỗi lần chạy gần nhất nếu phiên đang lỗi. Lệnh này chạy khi MCP server và Ollama đã tắt. Khi dùng `--db`, cả ba thao tác tạo, xem và tiếp tục phải dùng cùng file SQLite.

Mỗi lượt có một `request_id` cố định theo `run_id` và vai trò. Mỗi lần chạy hoặc tiếp tục, workflow cấp cho user và từng agent một token tạm thời chỉ dùng được trên kênh của phiên. Workflow thu hồi các token khi kết thúc. Token có thời hạn để tự hết hiệu lực nếu tiến trình điều phối bị dừng đột ngột. Khi tiếp tục, workflow chỉ khởi động những agent chưa lưu kết quả. Một lượt Ollama đang dở được chạy lại; kết quả đã lưu được dùng lại. Nếu dùng hai tiến trình MCP, truyền lại `--peer-port` và cấu hình Redis khi tiếp tục.

SQLite cấp quyền điều phối phiên trong 10 giây và tiến trình điều phối gia hạn quyền khi còn chạy. Khi worker lỗi, tiến trình điều phối lưu lỗi và nhả quyền. Nếu tiến trình điều phối bị tắt đột ngột, các tiến trình con tự dừng khi mất kết nối với nó và phiên có thể tiếp tục sau khi quyền cũ hết hạn.

## Xác thực và phân quyền theo kênh

[access.py](access.py) là CLI quản trị trên máy chứa SQLite. Mỗi token gắn với một tên user hoặc agent và bắt đầu với quyền rỗng. Khi dùng `--db`, CLI quản trị và MCP server cần trỏ tới cùng file.

```sh
uv run --locked access.py issue reviewer --kind agent
uv run --locked access.py grant CREDENTIAL_ID ke-hoach read post watch
```

Lệnh `issue` in `credential_id` và token một lần. Dùng ID để quản lý quyền và nhập token vào terminal của client. SQLite lưu hash của token. Với HTTP, client tự gửi `Authorization: Bearer …`. Với stdio, host truyền token vào môi trường của tiến trình server.

```sh
read -r -s BUILD_MCP_TOKEN
export BUILD_MCP_TOKEN
```

| Quyền | Cho phép |
| --- | --- |
| `read` | Gọi `read_messages` và đọc resource trạng thái kênh |
| `post` | Gọi `post_message` với `sender` trùng tên trên token |
| `watch` và `read` | Mở subscription để nhận thông báo mới của kênh |

Server kiểm tra từng URI trước khi xác nhận subscription và kiểm tra lại quyền khi phân phối từng thông báo, kể cả qua Redis. Thu hồi toàn bộ quyền trên một kênh bằng `access.py revoke-channel CREDENTIAL_ID CHANNEL`, hoặc hủy token bằng `access.py revoke-token CREDENTIAL_ID`. HTTP dùng bearer token cấp thủ công và lắng nghe trên localhost. Quyền quản trị CLI dựa vào quyền truy cập file SQLite của hệ điều hành. [MCP SDK Subscriptions](https://py.sdk.modelcontextprotocol.io/handlers/subscriptions/#deciding-who-may-watch)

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

Server và workflow mặc định dùng file `.build-mcp/history.sqlite3` trong thư mục dự án. Cả hai lệnh nhận `--db PATH` để chọn file khác. SQLite giữ lịch sử khi server tắt, và thư mục dữ liệu mặc định được Git bỏ qua.

Mở lại server bằng `uv run --locked server.py --http`. Dùng token có quyền `read` trên kênh đã lưu, rồi thay `ke-hoach-<id>` bằng tên kênh workflow đã in:

```sh
uv run --locked agent.py history 'ke-hoach-<id>' --after-position 0 --limit 2
uv run --locked agent.py history 'ke-hoach-<id>' --after-position 2 --limit 2
```

`post_message` trả về vị trí của tin trong kênh, bắt đầu từ 1. Khi cần gửi lại một yêu cầu, truyền cùng `request_id`, kênh, người gửi và nội dung. Server trả về vị trí đã lưu. Nếu nội dung khác với yêu cầu trước trong cùng kênh và người gửi, tool trả lỗi. `request_id` là đối số của tool và được lưu trong SQLite.

Tool `read_messages(channel, after=0, limit=None)` đọc các tin có vị trí **lớn hơn** `after`, theo thứ tự đăng. `limit` nhận giá trị từ 1 đến 100 khi đọc một trang. Lệnh `history` bỏ `--limit` sẽ tự ghép các trang.

## Thông báo tin mới

Agent dùng `subscriptions/listen` của MCP `2026-07-28` để theo dõi resource của kênh. Server lưu tin vào SQLite rồi gửi `notifications/resources/updated` mang URI của kênh. Agent đọc phần lịch sử mới qua `read_messages`, từ vị trí cuối đã đọc.

Agent đợi server xác nhận đăng ký trước khi đọc trang đầu. Nếu luồng thông báo kết thúc hoặc bị ngắt, agent đăng ký lại và đọc bù từ SQLite. Mặc định, mỗi tiến trình MCP tự phát thông báo tới các client đang kết nối với nó. [MCP Python SDK Subscriptions](https://py.sdk.modelcontextprotocol.io/client/subscriptions/)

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

Workflow khởi động hai tiến trình MCP. Writer và tester kết nối cổng `8766`, reviewer kết nối cổng `8767`. Hai server dùng cùng file SQLite và một Redis Stream. Tác vụ gửi thông báo ghi URI kênh vào Redis sau khi tin đã được lưu. Mỗi server giữ cursor Redis riêng và chờ bằng `XREAD BLOCK 0`. Khi có sự kiện, nó phát thông báo MCP tới client đã đăng ký kênh đó. Redis chuyển URI và SQLite giữ nội dung tin. [Redis XREAD](https://redis.io/docs/latest/commands/xread/)

Để khởi động hai server riêng bằng `server.py --http`, dùng hai giá trị `--port` khác nhau, cùng file `--db` và cùng `--redis-url`. Có thể đặt URL bằng biến môi trường `BUILD_MCP_REDIS_URL`. Các file SQLite khác nhau dùng các Redis Stream khác nhau. Stream giữ một lượng sự kiện gần đây và SQLite giữ lịch sử qua các lần chạy.

### Khôi phục sau khi Redis gián đoạn

Với Redis được cấu hình, `post_message` ghi tin và mục cần gửi vào bảng `notification_outbox` trong cùng một giao dịch SQLite. Sau khi SQLite commit, tool trả về vị trí tin. Tác vụ gửi nhận quyền xử lý từng mục trong một khoảng thời gian, gửi URI sang Redis bằng `XADD` và xóa mục khi Redis xác nhận.

Khi Redis gián đoạn, mục chờ vẫn nằm trong SQLite và server tiếp tục thử gửi. Nếu server đang xử lý dừng, một server dùng cùng file SQLite có thể nhận lại mục đó khi hết thời hạn giữ. Sự kiện có thể được phát lại nếu Redis đã nhận nhưng kết quả xác nhận bị mất. Agent đọc theo vị trí, nên các tín hiệu lặp chỉ dẫn tới việc kiểm tra phần lịch sử mới. [Transactional outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)

Để chạy cả các test giữa hai tiến trình MCP, dùng Redis đang chạy:

```sh
BUILD_MCP_TEST_REDIS_URL=redis://127.0.0.1:6379/0 \
  uv run --locked python -m unittest discover -s tests -v
```

## Kiến trúc

```text
writer   ─┐
reviewer ─┼── read_messages / post_message ── MCP server
tester   ─┘

Mỗi agent ── POST /api/chat ── Ollama
```

Trong mỗi lượt chạy model, [agent.py](agent.py) đọc tối đa 20 tin mỗi yêu cầu MCP. Khi chờ một người gửi, agent tiếp tục từ vị trí cuối đã đọc. Agent đưa tối đa 20 tin vào prompt, giữ lại tin kích hoạt lượt nếu tin đó đã ra khỏi cửa sổ gần nhất. Agent gọi Ollama tại `127.0.0.1:11434` rồi đăng phản hồi vào cùng kênh. Giới hạn 20 tính theo số tin, còn cửa sổ ngữ cảnh của model là 4.096 token. [Kiến trúc MCP](https://modelcontextprotocol.io/docs/learn/architecture) · [Ollama Chat API](https://docs.ollama.com/api/chat)

## Giấy phép

[MIT](LICENSE)
