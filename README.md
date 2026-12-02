# 시장조사 기반 SLM 코인 자동매매

업비트 KRW 현물시장에서 새 사건이 관련 종목 가격에 서로 다른 시점에 반영되는지 검증한다. 기본 상태는 원화 보유다. 사건 연관성, 실제 매수 체결 흐름, 유동성, 비용을 함께 확인해 가상 진입을 판단하고 목표 순수익에 도달하면 청산한다.

초기 30일은 실시간 공개 데이터와 가상자금만 사용한다. 각 목표 순수익률 0.1%, 0.2%, 0.3%, 0.5%, 1.0%를 동일한 입력 스트림과 독립 원장으로 비교한다. 원장 하나의 초기 잔고는 100,000원이며 종목당 기준 주문액은 10,000원, 동시 보유 한도는 5종목이다. 주문액과 보유·손실 한도는 엔진 구현 단계에서 설정으로 관리한다.

## 1단계 실행 환경 확인

Windows PowerShell에서 이 프로젝트 폴더로 이동한 뒤 실행한다. Python 3.11 이상과 표준 라이브러리를 사용한다.

```powershell
python -X utf8 -B -m trader doctor
```

이 작업 환경에서 기본 Python 명령이 WindowsApps 별칭을 가리킬 때는 아래 경로로 실행할 수 있다.

```powershell
$tradePython = Join-Path $env:USERPROFILE '.cache/codex-runtimes/codex-primary-runtime/dependencies/python/python.exe'
& $tradePython -X utf8 -B -m trader doctor
```

`core_ready`는 Python 버전과 프로젝트 폴더의 SQLite WAL 쓰기·읽기 검증 결과다. 진단은 별도 임시 DB를 사용한다. `aiohttp`, `llama-server`, NVIDIA 도구 탐지 결과는 후속 단계의 준비 상태를 보여 준다.

| 경로 | 역할 |
| --- | --- |
| `trader/__main__.py` | CLI 환경 진단 |
| `DESIGN.md` | 아키텍처, 데이터 흐름, 개발 순서와 주요 결정 |

목표 운영 환경은 개인 Windows PC 한 대, RTX 4070 Ti 12GB, RAM 32GB, 24시간 실행이다. 비동기 수집에는 asyncio와 aiohttp를 사용한다. 저장에는 SQLite WAL, 추론에는 CUDA 기반 llama.cpp와 Qwen3-4B Q4를 계획한다.

2026-12-02 점검에서 Windows 11, Python 3.12.14, SQLite 3.53.1, 프로젝트 드라이브 여유 공간 약 50.4 GiB를 확인했다. WAL 쓰기·읽기는 통과했다. 이 Python에는 aiohttp가 없고 PATH에서 llama-server와 nvidia-smi를 찾지 못했다. 실제 GPU·RAM 구성과 CUDA 추론 성능은 미확인이다.

## 업비트 공개 시세 수신

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -X utf8 -B -m trader stream --seconds 30
```

시작할 때 공식 REST API에서 KRW 페어 목록을 조회하고, 단일 공개 WebSocket에서 현재가·실시간 체결과 BTC·ETH 호가를 함께 구독한다. `--markets KRW-BTC KRW-ETH`로 전체 구독 범위를 좁히고 `--orderbooks KRW-BTC`로 상세 호가 대상을 지정할 수 있다.

종목별·유형별 최신 메시지와 수신 시각을 RAM에 유지한다. 종료 시 유형별 메시지 수, 처리량, CPU 시간, 오류 및 최신 매수·매도 호가와 스프레드를 JSON으로 출력한다. 연결이 끊기면 RAM 상태를 비우고 재연결한다. [페어 목록 API](https://docs.upbit.com/kr/reference/list-trading-pairs) · [WebSocket 가이드](https://docs.upbit.com/kr/reference/websocket-guide)

현재가의 가격·24시간 거래량·거래 상태, 체결의 가격·수량·방향·식별자·체결 시각, 호가의 가격대별 가격·잔량을 검증한다. 필수 필드가 잘못된 메시지는 오류 건수에 포함한다. `receive_lag_ms`는 유형별 최근 실시간 메시지 최대 4,096건에서 거래소 메시지 시각과 PC 수신 시각의 차이를 집계하며 평균과 p50·p95·p99를 제공한다. 스냅샷은 이 통계에서 제외하며, 측정값에는 양쪽 시계의 오차가 포함될 수 있다. [현재가](https://docs.upbit.com/kr/reference/websocket-ticker) · [체결](https://docs.upbit.com/kr/reference/websocket-trade) · [호가](https://docs.upbit.com/kr/reference/websocket-orderbook)

종목마다 수신 순서 기준 최근 체결을 최대 256건 보관한다. 창 안에서 중복 체결 번호를 제외하고 거래량, 원화 거래대금, 매수 체결량을 증분 갱신한다. `recent_trades`는 상세 호가 대상의 체결 수, 거래량, 원화 거래대금, 전체 체결량에서 매수 체결량이 차지하는 비중을 표시한다. `buffered_trades`는 전체 종목에 남아 있는 체결 수다.

### SQLite 일괄 저장

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader stream --seconds 30 --db data/market.sqlite3
```

`--db`를 지정하면 로컬 수신 시각의 분 단위로 종목마다 첫 실시간 현재가를 저장한다. 표본에는 거래소·수신 시각, 가격, 24시간 거래량, 거래 상태가 포함된다. 같은 DB로 다시 실행해도 종목과 수신 분이 같으면 기존 행을 유지한다. 최대 4,096개 표본을 큐에 넣고 별도 스레드에서 최대 256개씩, 첫 표본을 꺼낸 뒤 최대 1초를 기다려 커밋한다. 정상 종료 시 남은 배치를 저장한다. 큐 포화와 쓰기 실패는 `storage.dropped`에 집계하고 종료 코드에 반영한다.

장시간 운영에는 OneDrive 동기화 범위 밖의 DB 경로를 사용할 수 있다. 자동 보존 기간·디스크 한도와 사건 구간 체결·호가 원본 저장은 후속 구현 항목이다.

### 공식 RSS 동시 수집

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -X utf8 -B -m trader stream --seconds 30 --db data/market.sqlite3 --news fed ecb
```

연준 통화정책은 60초, ECB 보도자료는 120초, 미국 노동통계국 CPI(`bls-cpi`)는 300초 간격으로 각각 조회한다. 각 피드는 시세 수신과 별도 비동기 작업에서 동일 HTTP 연결 풀을 사용한다. 서버가 제공하면 ETag와 Last-Modified로 조건부 조회한다. RSS 요청의 TLS 검증에는 운영체제 인증서 저장소를 사용한다. 출처 오류는 해당 피드에 기록되며 시세 수집은 계속된다.

`news_items`는 출처, 원문 URL, 제목, RSS 요약, 공개 시각(UTC), 최초 수집 시각을 저장한다. 확인할 수 없는 공개 시각은 NULL로 둔다. 업비트 공식 공지 푸시는 API 키 인증이 필요한 별도 연동이다. [연준 RSS](https://www.federalreserve.gov/feeds/feeds.htm) · [ECB RSS](https://www.ecb.europa.eu/home/html/rss.en.html) · [BLS CPI 발표](https://www.bls.gov/cpi/news.htm) · [업비트 공지 WebSocket](https://docs.upbit.com/kr/reference/websocket-announcement)

같은 출처·항목 ID에서 정규화한 제목과 요약의 해시가 같으면 반복 수집을 건너뛴다. 같은 ID의 텍스트가 바뀌면 해당 사건에 버전을 추가한다. 항목 ID가 달라도 제목·요약 해시와 확인된 공개 시각이 모두 같으면 같은 사건 버전에 연결한다. 기존 DB의 최초 수집 행은 첫 실행에서 자동 이관된다.

`news_observations`에서 출처별 원문 URL과 수집 시각을, `news_event_versions`에서 사건별 내용 변경 이력을 조회할 수 있다. CLI의 신규 행 카운터는 실행 중 수집된 건을 집계한다. 정규화는 요약의 HTML 표기, 공백, 유니코드 표현과 대소문자 차이를 줄인다. 다른 문장으로 작성된 보도와 내용 변경의 중요도는 후속 분석 대상이다.

### 로컬 SLM 속도 측정

공식 Windows llama.cpp 빌드의 `llama-server.exe`와 Qwen GGUF를 사용한다. 서버를 시작한 뒤 프로젝트 폴더의 두 번째 터미널에서 측정한다. 검증에 사용한 바이너리와 가중치는 프로젝트의 `.llama/`와 `models/`에 있다. [llama.cpp 릴리스](https://github.com/ggml-org/llama.cpp/releases/tag/b12910) · [Qwen3-4B 가중치](https://huggingface.co/Qwen/Qwen3-4B-GGUF/blob/main/Qwen3-4B-Q4_K_M.gguf)

```powershell
$slmServer = Get-ChildItem .llama/b12910-cpu -Recurse -Filter llama-server.exe | Select-Object -First 1
& $slmServer.FullName -m models/Qwen3-4B-Q4_K_M.gguf --host 127.0.0.1 --port 18080 -ngl 0 -c 2048 -t 4 -np 1 --jinja --no-webui
```

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader slm-bench --port 18080 --runs 5
```

같은 합성 뉴스 입력으로 예열 1회와 측정 5회를 수행한다. 프롬프트 캐시를 끄고 JSON 응답을 검증한 뒤 요청 지연과 입력·출력 토큰, 종단 간 출력 토큰 처리량을 표시한다. 지연에는 입력 처리와 로컬 HTTP 왕복이 포함된다. RTX 4070 Ti 환경에서는 해당 드라이버에 맞는 CUDA 빌드와 `-ngl 99`를 사용해 같은 CLI로 측정할 수 있다. [llama.cpp 서버 옵션](https://github.com/ggml-org/llama.cpp/tree/master/tools/server)

회사 PC에서는 개발과 짧은 CPU 검증을 수행한다. 집 PC에서는 Git으로 소스를 받아 Python 의존성, 공식 llama.cpp CUDA 빌드 및 모델 가중치를 설치한 뒤 GPU 성능과 장시간 가상 운영을 검증한다. `.llama/`, `models/`, `data/`, `.deps/`, `.env`는 Git에서 제외한다.

### 저장된 사건 분석

로컬 llama.cpp를 실행하고 공식 RSS 수집으로 만든 DB를 지정한다.

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader analyze --db data/market.sqlite3 --port 18080 --limit 5
```

미분석 사건 버전을 최초 수집 순서대로 처리한다. 모델은 제목과 RSS 요약에서 영향 방향, 관련 티커, 판단 점수와 예상 지속시간을 추출한다. 프로그램은 업비트 공개 마켓 목록으로 티커를 검증하고, 형식이 유효한 결과와 분석 시작·완료 시각을 `event_analysis`에 저장한다. 다음 실행은 저장된 버전을 건너뛴다. 배치 한 번에 한 프로세스를 사용한다. 모형 점수와 TTL은 후속 시장 반응 검증에 사용할 추정값이다.

### 사건 전후 체결과 가격 반응

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader stream --seconds 600 --db data/market.sqlite3 --capture-trades KRW-BTC KRW-ETH
.\.venv\Scripts\python.exe -X utf8 -B -m trader reaction --db data/market.sqlite3 --event 1 --version 1 --bps 20
```

`--capture-trades`로 지정한 종목의 체결을 저장한다. 가격 반응을 계산하려면 사건 전후로 해당 종목의 원본 체결이 필요하다. 첫 버전에 확인된 공개 시각이 있으면 그 시각을 사용한다. 공개 시각이 없거나 개정 버전이면 최초 수집 시각을 사용한다. 그 시각 전에 실제 수신한 체결에서 직전 가격을 찾고, 1·3·5·10·30·60·300초 시점별 가격과 관측된 최대 상승·하락폭을 출력한다. 해당 시점까지 들어온 체결이 없거나 오래됐거나 기록이 그 전에 끝난 경우 가격은 NULL이다. 기본 신선도 한도는 10초다.

기본 임계값은 20bp(0.2%)다. 모델 영향 방향의 첫 임계값 통과를 수신 시각 순으로 비교하고 해당 체결의 거래소 시각도 기록한다. 영향이 중립이면 절대 움직임을 집계한다. 임계값은 반응 측정 설정이다. 지정 종목의 수동 수집으로 검증하며, 사건 기반 자동 캡처와 연결 공백 검증은 후속 운영 항목이다.

### 호가 기반 가상 주문 재생

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader stream --seconds 30 --db data/market.sqlite3 --capture-books
.\.venv\Scripts\python.exe -X utf8 -B -m trader paper --db data/market.sqlite3 --orders data/orders.json --fee-bps 5
```

`--capture-books`는 상세 호가 대상의 실시간 호가와 잔량을 저장한다. 주문 예시의 `at_ms`는 기록 구간에 맞는 UTC 유닉스 밀리초로 교체한다. `buy.krw`는 수수료를 제외한 주문 금액으로 생략하면 10,000원이다. `sell.quantity`를 생략하면 주문 시점의 가용 수량을 매도 대상으로 한다.

```json
[
  {"at_ms": 1796170000000, "market": "KRW-BTC", "side": "buy", "krw": "10000"},
  {"at_ms": 1796170005000, "market": "KRW-BTC", "side": "sell"}
]
```

재생할 때마다 가상 원화 100,000원에서 시작한다. 기본 주문 지연은 250ms, 지연 후 호가 대기는 최대 2초다. 신선한 호가를 받으면 유리한 가격부터 수량을 소진하고, 같은 호가 메시지의 수량은 같은 방향 주문에 한 번만 배정한다. 체결이 없으면 예약 금액·수량을 해제한다. JSON에 체결 여부, 체결 금액·수량, 호가 단계 이동으로 생긴 슬리피지, 수수료와 잔고를 출력한다. 예시의 5bp는 실험 입력이다. 최소 주문액 5,000원과 표시 호가를 사용하며, 가상 수량은 소수점 8자리로 내림한다. 지정가 큐와 사건 기반 자동 진입은 후속 구현 항목이다. [업비트 KRW 주문 정책](https://docs.upbit.com/kr/docs/krw-market-info) · [적용 수수료 조회](https://docs.upbit.com/kr/reference/available-order-information)

`paper`의 기본 한도는 매수 주문당 10,000원, 전체 매수 원금 50,000원, 동시 보유 5종목이다. 한도는 `--max-order-krw`, `--max-exposure-krw`, `--max-positions`로 변경하며 미체결 매수 예약도 포함한다.

`--target-bps 30 --stop-bps 100 --daily-loss-krw 2500`을 추가하면 자동 청산 및 일일 매수 제한을 재생한다. 숫자는 실험 입력이다. 매수 원가와 매도 예상 대금에 양쪽 수수료를 반영한다. 목표는 전량을 소화할 호가가 확인될 때 적용하고 손절은 현재 매도 가능한 수량의 예상 손익으로도 판단한다. 실제 가상 체결은 지정 지연 이후의 호가에서 발생하므로 트리거 시점의 예상 수익과 달라질 수 있다. 일일 실현 손실 한도에 도달하면 해당 KST 날짜의 신규 매수와 미체결 매수를 차단하며, 이미 보유한 종목의 매도는 계속 처리한다. 보고서는 평균 원가 기준의 실현 손익과 KST 날짜별 합계를 제공한다.

### 목표 순수익률 비교

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader paper --db data/market.sqlite3 --orders data/orders.json --fee-bps 5 --compare-targets
```

0.1%, 0.2%, 0.3%, 0.5%, 1.0% 목표를 같은 주문과 동일한 SQLite 읽기 스냅샷으로 재생한다. 각각 100,000원으로 시작하며 잔고, 호가 소진량, 실현 손익과 위험 한도를 독립적으로 관리한다. 필요하면 `--end-ms`로 공통 평가 종료 시각을 지정한다.

승률은 매도가 체결돼 손익이 확정된 건을 기준으로 하며, 부분 매도도 한 건에 포함한다. 최대 낙폭은 누적 실현 손익의 고점 대비 최대 하락액이다. 비용은 실제 가상 수수료와 최우선 호가 대비 호가 깊이 슬리피지를 각각 제공한다. 최종 순손익은 평가 종료 시점에 남은 포지션을 수수료 차감 후 청산 가능한 호가로 평가한다. 종목 하나라도 2초 이내 호가에서 전량을 평가할 수 없거나 최소 주문액에 못 미치면 최종 순손익은 NULL이고 실현 손익은 그대로 제공한다. 30일 평가에는 사건과 연결된 진입 주문 및 연속 호가 기록이 필요하다.

### 사건 학습 데이터셋

아래 PowerShell 7 예시의 경계 시각을 집 PC의 관측 기간에 맞게 지정한다.

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader dataset --db data/market.sqlite3 --train-until '2026-12-20T00:00:00+09:00' --validation-until '2026-12-26T00:00:00+09:00' > data/events.jsonl
```

각 줄은 사건 버전 하나다. `input`은 최초 수집 시점에 확보한 제목과 RSS 요약이다. `model_output`은 기존 모델의 추정이고, `market_labels`는 최초 수집 시각을 기준으로 체결에서 계산한 300초 수익률(bp)과 방향을 기록한다. 방향 기본 임계값은 ±20bp이며 `--label-bps`로 조정한다. 중간 시점 가격과 관측 상승·하락폭도 포함된다. 시장 라벨은 SLM이 관련 후보로 뽑은 종목에 한해 만들며 매매 비용이나 인과관계는 별도 평가가 필요하다.

`--train-until`은 검증 시작, `--validation-until`은 테스트 시작이다. 사건 최초 수집 순서로 분할하고 다른 구간에 속하는 개정 버전과 분할 경계에 걸친 관측 창을 제외한다. 300초 가격 확인에 쓰는 여유 시간(기본 10초)도 관측 창에 포함한다. `--observed-until`로 관측 마감 시각을 더 앞당길 수 있다. stdout에는 JSONL만 출력하고 stderr에는 구간별 저장 수와 제외 사유를 출력한다. 장기 수집 전에는 JSONL이 비어 있을 수 있다.

### 사건 기준 자동 수집

집 PC에서 로컬 CUDA llama.cpp를 먼저 실행하고 별도 PowerShell에서 수집을 시작한다.

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader stream --seconds 3600 --db data/home-market.sqlite3 --news fed ecb --event-model-port 18080
```

수집기와 추론 작업은 동시에 실행된다. 이 실행에서 처음 수집한 사건과 개정 버전을 분석한다. 새 사건은 공개 시각이 확인되고 수집 기준 6분 이내일 때 자동 분석한다. 이를 통해 기동 시 이전 RSS 목록이 한꺼번에 추론되는 것을 막는다. 관련 종목이 나오면 기존 RAM 버퍼에 남아 있는 수집 직전 최대 10초 및 추론 중 체결을 DB로 보낸다. 이후 최초 수집 시각부터 310초까지 해당 종목의 실시간 체결·호가를 보존한다.

이벤트별 호가 대상은 기존 WebSocket에서 갱신하며 임시 대상은 동시에 최대 20종목이다. 사건 전 체결은 종목당 최근 256건 버퍼 범위에서 복원되며 상세 호가는 구독 이후부터 확보된다. `event_capture` 출력에서 저장한 분석 수, 구독 갱신 수, 사건 직전 체결 부족과 오류를 확인한다. 연속 운영 중 발생한 연결 공백과 디스크 보존 정책은 장기 검증 항목이다.

### 추가 학습 전 방향 비교

```powershell
.\.venv\Scripts\python.exe -X utf8 -B -m trader evaluate --dataset data/events.jsonl
```

기존 SLM 영향 방향을 영어 제목의 고정 키워드 규칙 및 항상 중립을 반환하는 기준선과 비교한다. 세 방식은 동일한 사건·종목의 300초 시장 라벨로 비교한다. 보고서에서 구간별 사건 버전 수와 사건·종목 쌍 수, 정확도, 클래스별 재현율, 관측된 클래스의 균형 정확도와 혼동 행렬을 확인할 수 있다. 기본 평가는 검증 집합이며 `--split test`는 마지막 평가에 사용한다. 중복 버전, 사건의 구간 혼입, 구간 시간 역전은 오류로 처리한다.

현재 라벨은 SLM이 고른 종목에서만 관측되므로 비교 범위는 그 종목의 방향이다. 종목 발굴, 거래 비용을 포함한 수익성, 모델의 실시간 응답 지연 효과는 별도 검증이 필요하다. 선택 구간에 표본이 없으면 `insufficient_data`를 반환한다.
