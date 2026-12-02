# Lumen Trace

[English](README.md)

AI 에이전트와 MCP(Model Context Protocol) 서버를 위한 로컬 퍼스트 Flight Recorder 및 결정론적 분기(Fork) 리플레이어입니다.

Lumen Trace는 LLM 스트리밍 엔드포인트(OpenAI, Anthropic, Gemini, OpenRouter SSE)와 `stdio` MCP JSON-RPC 2.0 서버 사이에서, 에이전트 코드를 바꾸지 않고 토큰 델타, 툴 호출, 리소스 조회, TTFT·총 지연 시간, 토큰 사용량을 단일 SQLite 아카이브(`.trace`)로 기록합니다. 콘텐츠 주소화(SHA-256) 및 압축 블롭 구조로 저장되므로 `.trace` 파일 하나를 PR에 첨부하거나 `sqlite3`로 즉시 조회할 수 있으며, 30스텝 실행 중 23스텝에서 실패했을 때 `0..22` 스텝은 카세트에서 수 밀리초 내에 무비용 재생하고 23스텝부터 수정된 프롬프트·모델로 분기 실행(Time-travel Fork)할 수 있습니다.

- [설계 문서](docs/design.md) — 아키텍처 원칙, `.trace` SQLite 스키마, 정규화 카세트 해시, SSE/MCP 와이어탭 상태 머신, 생태계 어댑터 명세
- [로드맵 및 검증 게이트](ROADMAP.md) — 마일스톤별 완료 조건과 성능·정합성 수용 기준
- [작업 규칙](AGENTS.md) — 디렉터리 경계, 툴체인 핀, CI 검증 명령

## 구성

| 경로                          | 스택                                               | 역할                                                                                                                         |
| ----------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-trace-format`   | Rust 1.100, SQLite WAL, SHA-256, Deflate           | `.trace` 단일 파일 포맷, 중복 제거 압축 블롭 보트, 정규화 카세트 해시, 분기 계보 관리                                        |
| `crates/lumen-trace-proxy`    | Rust 1.100                                         | 임의 청크 경계에 안전한 SSE 이벤트 파서(토큰 타이밍·사용량) 및 양방향 MCP JSON-RPC 2.0 상관관계 분석기                       |
| `crates/lumen-trace-recorder` | Rust 1.100, Tokio, hyper, reqwest (rustls)         | 실시간 기록: HTTP/SSE 패스스루 프록시, stdio MCP 릴레이, 아카이브 기록 스레드                                                |
| `crates/lumen-trace-cli`      | Rust 1.100, Clap                                   | `lumen-trace` 단일 바이너리 (`proxy`, `mcp`, `demo`, `inspect`, `verify`, `fork`, `export`)                                  |
| `crates/lumen-trace-gates`    | Rust 1.100                                         | 설계 문서의 측정 게이트를 재현하는 워크로드와 실행기                                                                         |
| `packages/core`               | TypeScript 7.1 (`tsrs`)                            | `@lumen-trace/core` 결정론적 `ForkSession` 리플레이 엔진, `.trace` 리더 및 `@lumen-ticks/core`·`@lumen-timeline/core` 어댑터 |
| `apps/console`                | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | 스텝 워터폴, 분기 스크러버, 페이로드 검증을 제공하는 Flight Deck 웹 콘솔                                                     |

## 시작하기

```sh
mise trust
mise install
mise run check
```

CLI로 `.trace` 기록을 만들고, 조회·검증한 뒤 콘솔용 번들로 내보냅니다:

```sh
cargo run -p lumen-trace -- demo session.trace
cargo run -p lumen-trace -- inspect session.trace
cargo run -p lumen-trace -- verify session.trace
cargo run -p lumen-trace -- export session.trace -o session.json
```

Flight Deck 웹 콘솔은 데모 기록으로 열리며, `.trace` 아카이브(브라우저에서 무결성 검증)나 `lumen-trace export`로 만든 번들을 열거나 끌어다 놓으면 해당 기록을 보여 줍니다:

```sh
pnpm dev:console
```

## 실행 중인 에이전트 기록하기

프록시를 띄우고 에이전트 SDK가 공급자 대신 프록시를 보게 합니다. 스트리밍 여부와 관계없이 응답은 그대로 전달되며, 요청·응답 본문만 기록하고 헤더와 API 키는 저장하지 않습니다:

```sh
lumen-trace proxy --archive session.trace --run-id run-1
# lumen-trace proxy listening on http://127.0.0.1:8787
export OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1
export ANTHROPIC_BASE_URL=http://127.0.0.1:8787/anthropic
```

`openai`, `anthropic`, `openrouter`, `gemini` 라우트가 내장되어 있고, `--route NAME=URL`로 로컬 모델 서버 등을 추가할 수 있으며 `GET /`로 목록을 볼 수 있습니다.

MCP 클라이언트 설정에서 각 stdio MCP 서버 명령을 감싸면 같은 run에 기록됩니다:

```json
{
  "command": "lumen-trace",
  "args": [
    "mcp",
    "--archive",
    "session.trace",
    "--run-id",
    "run-1",
    "--",
    "my-mcp-server",
    "--flag"
  ]
}
```

`LUMEN_TRACE_ARCHIVE`, `LUMEN_TRACE_RUN_ID`, `LUMEN_TRACE_AGENT` 환경 변수로도 같은 옵션을 지정할 수 있습니다. 프록시는 Ctrl-C로 종료하며, 기록된 스텝을 모두 쓴 뒤 종료합니다.

측정 게이트 실행 (릴리스 빌드, 목표치는 Apple M 시리즈 기준):

```sh
mise run gates
```

## 라이선스

[MIT](LICENSE)
