# Mayhem stdio 어댑터

[English](README.md)

Mayhem stdio 어댑터는 로컬 stdio 서버를 실행하는 MCP 클라이언트를 실행 중인 Mayhem Core에 연결합니다.

클라이언트와는 stdin/stdout으로 줄 단위 JSON-RPC 메시지를 교환하고, Core와는 Streamable HTTP로 통신합니다. 클라이언트에서 Core가 제공하는 세션 찾기, 메시지 전송, 질문과 답변 도구를 사용할 수 있습니다.



## 빌드

Rust와 Cargo 1.99 이상으로 어댑터 저장소 루트에서 실행합니다.

```sh
cargo build --locked
```

Cargo 기본 설정에서 바이너리는 `target/debug/mayhem-adapter-stdio`에 생성됩니다. `--release`를 추가하면 `target/release/`에 빌드합니다.



## MCP 클라이언트 연결

Mayhem Core를 실행하고 bearer token 파일의 위치를 확인합니다. MCP 클라이언트 설정에 stdio 서버 항목을 추가합니다. 다음은 `mcpServers`를 사용하는 클라이언트의 예입니다.

```json
{
  "mcpServers": {
    "mayhem": {
      "command": "/absolute/path/to/mayhem-adapter-stdio",
      "env": {
        "MAYHEM_MCP_URL": "http://127.0.0.1:3000/mcp",
        "MAYHEM_BEARER_TOKEN_FILE": "/absolute/path/to/local.bearer"
      }
    }
  }
}
```

- `command`: 어댑터 바이너리의 절대 경로입니다. 클라이언트가 어댑터를 자식 프로세스로 실행합니다.
- `MAYHEM_MCP_URL`: Core의 전체 `/mcp` URL입니다. 원격 호스트에는 HTTPS를 사용하고 loopback에서는 HTTP도 사용할 수 있습니다. 예시는 [로컬 Compose 스택](https://github.com/miyu4u/mayhem-server/blob/main/Compose.yaml)의 기본 호스트 포트를 사용합니다.
- `MAYHEM_BEARER_TOKEN_FILE`: Core의 bearer token이 들어 있는 정규 파일의 절대 경로입니다. 파일 소유자는 어댑터를 실행하는 사용자여야 하며, 권한은 `0600`이어야 합니다. 심볼릭 링크는 허용하지 않습니다. 로컬 Compose 구성은 상태 디렉터리에 `local.bearer`를 생성합니다.

설정을 적용한 뒤 클라이언트를 다시 연결하고 서버의 도구 목록을 조회합니다. 어댑터는 MCP 메시지를 stdout에, 진단 메시지를 stderr에 출력합니다.



## 프로토콜 회귀 테스트

Python 3와 Cargo 기본 출력 디렉터리를 사용해 어댑터 저장소 루트에서 실행합니다.

```sh
cargo build --locked
python3 tests/runtime/test_protocol.py -v
```

테스트는 실제 어댑터를 로컬 HTTP fixture에 연결해 잘못된 입력 이후 복구, 초기화 순서, 중복 요청 ID 처리와 재사용, 입력 크기 경계를 확인합니다. 다른 위치에 빌드했다면 `MAYHEM_STDIO_TEST_BINARY`에 바이너리 경로를 지정합니다.



## 통합 fixture 실행

[Mayhem](https://github.com/miyu4u/mayhem-interconnect)의 `packages/mayhem-adapter-stdio/` 체크아웃에서 Python 3와 Cargo 기본 출력 디렉터리를 사용해 실행합니다. `CARGO_TARGET_DIR`를 지정했다면 옵션에 실제 바이너리 경로를 전달합니다.

```sh
cargo build --locked --manifest-path ../mayhem-server/Cargo.toml -p mayhem-core -p mayhem-migrations
cargo build --locked
python3 tests/runtime/verify.py \
  --core ../mayhem-server/target/debug/mayhem-core \
  --migration ../mayhem-server/target/debug/mayhem-migrations \
  --proxy target/debug/mayhem-adapter-stdio \
  --full --cancellation
```

[Fixture](tests/runtime/verify.py)는 임시 SQLite 데이터베이스로 Core와 어댑터를 직접 실행합니다. 도구 검색, 질문과 답변 왕복, 요청 취소를 검증합니다.



## 라이선스

[MIT](LICENSE)
