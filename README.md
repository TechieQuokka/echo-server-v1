# echo-server-v1

Rust로 작성한 WebSocket 기반 채팅 에코 서버 프로토타입입니다.

## 기술 스택

- **Rust** (edition 2021)
- **tokio** — 비동기 런타임
- **tokio-tungstenite** — WebSocket 지원
- **serde / serde_json** — JSON 직렬화
- **tracing** — 구조화된 로깅
- **uuid** — 클라이언트 식별자 생성

## 실행 방법

```bash
cargo run
```

서버는 기본적으로 `ws://127.0.0.1:8080` 에서 실행됩니다.

로그 레벨 조정:

```bash
RUST_LOG=debug cargo run
```

## 구조

```
src/
├── main.rs      # 진입점, TCP 리스너
├── handler.rs   # WebSocket 연결 처리
├── message.rs   # 메시지 타입 정의
└── state.rs     # 서버 상태 관리
```
