# Build MCP

MCP server bằng Python với hai transport. Client có thể gọi tool qua `stdio`. Nhiều agent chạy với Ollama có thể đọc và đăng tin nhắn qua cùng một server Streamable HTTP.

## Cài đặt

Cần Python 3.11 trở lên và [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uv sync --locked
```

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

[workflow.py](workflow.py) mở một MCP server riêng ở `127.0.0.1:8766`, khởi động ba tiến trình agent và đăng yêu cầu vào kênh `ke-hoach`. Mỗi agent tự gọi `read_messages` định kỳ tới khi thấy tin của người gửi mà nó đang chờ. Thứ tự phản hồi là `user → writer → reviewer → tester`. Mỗi agent đăng một phản hồi rồi thoát. Sau cùng workflow đọc, in lịch sử qua MCP và tắt server. Dùng `--port` nếu cổng mặc định đang được dùng.

## Chạy từng agent

Trong terminal thứ nhất, khởi động MCP server:

```sh
uv run --locked server.py --http
```

Trong terminal thứ hai, chạy từng agent theo thứ tự:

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

## Kiến trúc

```text
writer   ─┐
reviewer ─┼── read_messages / post_message ── MCP server
tester   ─┘

Mỗi agent ── POST /api/chat ── Ollama
```

[agent.py](agent.py) đọc lịch sử kênh qua endpoint MCP trên localhost, đưa lịch sử vào prompt và gọi Ollama tại `127.0.0.1:11434`. Sau đó agent đăng phản hồi vào cùng kênh. Mỗi lượt đọc những tin đã đăng tại thời điểm gọi `read_messages` và gửi lịch sử vào cửa sổ ngữ cảnh 4.096 token của model.

MCP server lưu lịch sử theo tên kênh trong RAM. Khởi động lại server sẽ xóa lịch sử. [Kiến trúc MCP](https://modelcontextprotocol.io/docs/learn/architecture) · [Ollama Chat API](https://docs.ollama.com/api/chat)

## Giấy phép

[MIT](LICENSE)
