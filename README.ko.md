# Lumen Trace

[English](README.md)

AI 에이전트와 MCP(Model Context Protocol) 서버를 위한 로컬 퍼스트 Flight Recorder 및 결정론적 분기(Fork) 리플레이어입니다.

Lumen Trace는 LLM 스트리밍 엔드포인트(OpenAI, Anthropic, Gemini, OpenRouter SSE)와 `stdio`·Streamable HTTP MCP JSON-RPC 2.0 서버 사이에서, 그리고 에이전트가 보내는 OpenTelemetry GenAI 스팬을 받아, 에이전트 코드를 바꾸지 않고 토큰 델타, 툴 호출, 리소스 조회, TTFT·총 지연 시간, 토큰 사용량을 단일 SQLite 아카이브(`.trace`)로 기록합니다. 콘텐츠 주소화(SHA-256) 및 압축 블롭 구조로 저장되므로 `.trace` 파일 하나를 PR에 첨부하거나 `sqlite3`로 즉시 조회할 수 있으며, 30스텝 실행 중 23스텝에서 실패했을 때 `0..22` 스텝은 카세트에서 수 밀리초 내에 무비용 재생하고 23스텝부터 수정된 프롬프트·모델로 분기 실행(Time-travel Fork)할 수 있습니다.

- [설계 문서](docs/design.md) — 아키텍처 원칙, `.trace` SQLite 스키마, 정규화 카세트 해시, SSE/MCP 와이어탭 상태 머신, 생태계 어댑터 명세
- [로드맵 및 검증 게이트](ROADMAP.md) — 마일스톤별 완료 조건과 성능·정합성 수용 기준
- [작업 규칙](AGENTS.md) — 디렉터리 경계, 툴체인 핀, CI 검증 명령

## 구성

| 경로                          | 스택                                               | 역할                                                                                                                                                        |
| ----------------------------- | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-trace-format`   | Rust 1.100, SQLite WAL, SHA-256, Deflate           | `.trace` 단일 파일 포맷, 중복 제거 압축 블롭 보트, 정규화 카세트 해시, 분기 계보 관리                                                                       |
| `crates/lumen-trace-proxy`    | Rust 1.100                                         | 임의 청크 경계에 안전한 SSE 이벤트 파서(토큰 타이밍·사용량) 및 양방향 MCP JSON-RPC 2.0 상관관계 분석기                                                      |
| `crates/lumen-trace-recorder` | Rust 1.100, Tokio, hyper, reqwest (rustls), prost  | 실시간 기록: HTTP/SSE·MCP 패스스루 프록시, OTLP 스팬 수신기, stdio MCP 릴레이, 실시간 분기 데몬, 정가 기반 비용 계산, 아카이브 기록 스레드                  |
| `crates/lumen-trace-cli`      | Rust 1.100, Clap                                   | `lumen-trace` 단일 바이너리 (`proxy`, `mcp`, `serve`, `replay`, `demo`, `inspect`, `verify`, `fork`, `export`, `import`, `show`, `diff`, `prune`, `redact`) |
| `crates/lumen-trace-gates`    | Rust 1.100                                         | 설계 문서의 측정 게이트를 재현하는 워크로드와 실행기                                                                                                        |
| `packages/core`               | TypeScript 7.1 (`tsrs`)                            | `@lumen-trace/core` 결정론적 `ForkSession` 리플레이 엔진, `.trace` 리더 및 `@lumen-ticks/core`·`@lumen-timeline/core` 어댑터                                |
| `apps/console`                | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | 스텝 워터폴, 페이로드 검증, 스텝 수정·분기 실행과 결과 비교를 제공하는 Flight Deck 웹 콘솔                                                                  |
| `python`                      | Python 3.10+, 표준 라이브러리만 사용               | `lumen_trace`: `.trace` 리더, 정규화 JSON·카세트 키, `ForkSession`·`Cassette` 재생                                                                          |
| `e2e`                         | TypeScript, 공식 SDK, OpenTelemetry                | 실제 OpenAI·Anthropic·Google Gen AI·MCP·OTLP 클라이언트로 한 에이전트 세션을 하나의 run에 기록하는 종단 간 테스트                                           |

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

`openai`, `anthropic`, `openrouter`, `gemini` 라우트가 내장되어 있고, `--route NAME=URL`로 로컬 모델 서버 등을 추가할 수 있으며 `GET /`로 목록을 볼 수 있습니다. 각 호출의 비용은 공급자 정가로 계산하며, `--prices FILE`로 협상 단가나 새 모델 가격을 추가·대체할 수 있습니다.

WebSocket을 쓰는 라이브 API(OpenAI Realtime, Gemini Live)도 같은 라우트를 사용합니다. 예를 들어 `baseURL`을 `ws://127.0.0.1:8787/openai/v1`로 지정합니다. 세션 안의 답변마다 스텝 하나로 기록하고, 음성 데이터는 저장하지 않습니다.

Streamable HTTP MCP 서버도 프록시 뒤에 둘 수 있습니다. `--mcp-route weather=http://127.0.0.1:3000/mcp`를 주면 서버와의 세션을 모두 기록하며, MCP 클라이언트는 `http://127.0.0.1:8787/weather`에 연결합니다.

에이전트가 OpenTelemetry로 계측되어 있다면 스팬도 같은 프록시로 보냅니다. GenAI·MCP 스팬이 run의 스텝이 되며, 프록시나 MCP 릴레이가 이미 기록한 호출은 중복 기록하지 않습니다:

```sh
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:8787/v1/traces
```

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

`LUMEN_TRACE_ARCHIVE`, `LUMEN_TRACE_RUN_ID`, `LUMEN_TRACE_AGENT` 환경 변수로도 같은 옵션을 지정할 수 있습니다. 프록시는 Ctrl-C로 종료하며, 진행 중인 호출이 끝나기를 기다린 뒤(한 번 더 누르면 바로 끊음) 기록된 스텝을 모두 쓰고 run의 스텝을 호출 시작 순서로 번호 매긴 뒤 종료합니다. `lumen-trace mcp`는 클라이언트의 종료 절차를 서버에 그대로 전달하고, 응답받지 못한 요청도 기록합니다. 기록 중인 아카이브도 콘솔에서 열 수 있습니다.

프롬프트나 도구 결과에 들어 있는 잘 알려진 서비스의 키와 토큰은 `[redacted:KIND]`로 바꿔 저장합니다. 공급자에게 보내는 내용은 바뀌지 않습니다. `--redact REGEX`와 `--redact-field NAME`으로 직접 추가하고, `--no-redact`로 끌 수 있습니다. 그 밖의 비밀 값은 그대로 저장되므로 아카이브를 공유하기 전에 확인하세요.

## 아카이브 다루기

```sh
lumen-trace show session.trace --run-id run-1            # 스텝을 한 줄씩 표시
lumen-trace show session.trace --run-id run-1 --step 4   # 스텝 하나를 JSON으로 전부 표시
lumen-trace diff session.trace run-1 run-2               # 추가·삭제·변경된 호출 비교
lumen-trace prune session.trace --older-than-days 30     # 삭제 대상만 표시, --yes를 주면 삭제
lumen-trace redact session.trace clean.trace             # 공유용으로 자격 증명을 뺀 사본 생성
```

## 스텝을 수정해 실제로 분기 실행하기

`lumen-trace serve`는 아카이브를 콘솔에 연결하고 분기를 실행합니다. 콘솔을 띄운 다음, API 키를 환경 변수로 준 데몬을 실행하고 출력된 링크를 엽니다:

```sh
pnpm dev:console
OPENAI_API_KEY=sk-... lumen-trace serve session.trace
```

릴리스 빌드에는 콘솔이 바이너리에 들어 있어(`mise run build`로 직접 만들 수 있습니다) 데몬이 출력한 링크를 바로 열면 되고, `pnpm dev:console`은 필요 없습니다.

모델 호출 스텝을 고르고 **Edit and fork**를 누른 뒤 시스템 프롬프트, 도구, 요청을 고쳐 실행합니다. 앞 스텝은 카세트에서 재생하고 수정한 스텝만 공급자에게 보내며, 비용·토큰·지연 시간·도구 인자·응답 텍스트를 원본과 나란히 비교해 보여 줍니다. 분기는 아카이브에 별도 run으로 저장됩니다.

키는 `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `OPENROUTER_API_KEY`, `GEMINI_API_KEY`(또는 `GOOGLE_API_KEY`)에서 읽어 해당 공급자에게만 보내고 기록하지 않습니다. `--route NAME=URL`로 업스트림을 추가하고, `--api-key-env NAME=VARIABLE`로 그 키의 환경 변수를 지정하며, `--header NAME=HEADER:VALUE`로 `anthropic-beta`처럼 기록에 남지 않는 헤더를 보낼 수 있습니다. 출력된 링크에는 접근 토큰이 들어 있으므로 데몬이 실행되는 동안 비밀번호처럼 다루세요.

## 녹화본으로 에이전트 테스트하기

`lumen-trace replay`는 프록시 자리에서 녹화된 run으로 응답합니다. 네트워크, API 키, 비용이 필요 없습니다.

```sh
lumen-trace replay session.trace --run-id run-1
OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1 OPENAI_API_KEY=unused npm test
```

호출은 순서와 관계없이 내용으로 찾습니다. 녹화되지 않은 호출에는 404로 답하고, 녹화본과 어디서 달라졌는지(예: `messages[2].content`) 알려 줍니다. 그런 호출이 있었다면 `replay`는 종료 코드 1로 끝납니다. 에이전트가 직접 실행하는 도구는 다시 실행되고, MCP 서버는 프록시에서처럼 `/NAME`에서 응답합니다.

TypeScript나 Python의 `ForkSession`으로 만든 fork는 번들 JSON으로 저장한 뒤 `lumen-trace import session.trace fork.json`으로 아카이브에 추가할 수 있습니다.

## 측정 게이트

릴리스 빌드로 실행하며, 목표치는 Apple M 시리즈 기준입니다:

```sh
mise run gates
```

## Python에서 카세트 사용하기

표준 라이브러리만 쓰는 [`lumen_trace`](python) 패키지로 `.trace` 아카이브를 (모든 페이로드를 검증하며) 읽고 테스트에서 재생할 수 있습니다:

```python
from lumen_trace import Cassette, read_trace_archive

run = read_trace_archive("session.trace").run("run-1")
cassette = Cassette.from_run(run)
result = cassette.response("mcp_tool_call", "mcp://fs", {"method": "tools/call", "params": params})
```

## 라이선스

[MIT](LICENSE)
