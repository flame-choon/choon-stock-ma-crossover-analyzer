# Stock Moving Average Crossover Analyzer Lambda Function

## Project Overview

이 Lambda 함수는 DynamoDB에 저장된 주식 티커 목록을 조회하여, Financial Modeling Prep (FMP) API로부터 히스토리컬 종가 데이터를 가져와 이동평균선 골든크로스/데드크로스 조건 및 MACD 골든크로스/데드크로스 상태를 분석하고, 조건을 충족하는 티커 목록을 S3에 저장합니다.

### 목적
- 자동화된 기술적 분석을 통한 투자 기회 발견
- 15일/50일/120일 이동평균선 기반 골든크로스 및 데드크로스 패턴 감지
- MACD(12/26/9) 기반 골든크로스/데드크로스 상태 감지
- 일일 분석 결과의 체계적 저장 및 추적

## Architecture & Workflow

```
Lambda 실행
    ↓
1. SSM Parameter Store에서 FMP API 키 조회
    ↓
2. DynamoDB 'choon-mega-cap-tickers' 테이블 Scan (페이지네이션)
    ↓
3. asyncio + aiohttp로 FMP API 병렬 호출 (Semaphore 40개 동시성)
    ↓
4. 각 티커별 15일/50일/120일 이동평균선 계산
    ↓
5. MACD(12/26/9) 계산 및 골든크로스/데드크로스 상태 판별
    ↓
6. 이동평균선 골든크로스/데드크로스 조건 판별
    ↓
7. 결과를 S3에 JSON으로 저장
    ↓
8. SQS로 결과 메시지 전송 (리포트 생성 트리거)
    ↓
CloudWatch Logs에 실행 요약 기록
```

## Core Components

### 1. Constants (lines 27-50)

```python
DEFAULT_DYNAMODB_TABLE = "choon-mega-cap-tickers"  # 기본 DynamoDB 테이블명
DEFAULT_S3_PREFIX = "stocks/"                      # 기본 S3 프리픽스
DEFAULT_CONCURRENCY_LIMIT = 40                     # 기본 동시 API 요청 수
HISTORICAL_DAYS_LOOKBACK = 180  # API 조회 범위 (약 9개월)
SMA_SHORT_PERIOD = 15           # 단기 이동평균
SMA_MEDIUM_PERIOD = 50          # 중기 이동평균
SMA_LONG_PERIOD = 120           # 장기 이동평균
MACD_FAST_PERIOD = 12           # MACD Fast EMA 기간
MACD_SLOW_PERIOD = 26           # MACD Slow EMA 기간
MACD_SIGNAL_PERIOD = 9          # MACD Signal EMA 기간
MAX_RETRIES = 3                 # API 재시도 횟수
RETRY_BASE_DELAY = 1.0          # 재시도 기본 대기 시간 (초)
FMP_API_BASE_URL = "https://financialmodelingprep.com/stable"  # FMP API 기본 URL
FAILURE_THRESHOLD = 0.5         # 실패율 임계값 (50%)
TIMEOUT_BUFFER_SECONDS = 10     # Lambda 타임아웃 버퍼 (초)
SSM_PARAMETER_NAME = "/prd/key/fmp"  # SSM 파라미터 이름
```

**수정 시 고려사항:**
- `HISTORICAL_DAYS_LOOKBACK`: 180일은 120일 이동평균 + 여유분. 줄이면 데이터 부족 에러 증가
- `DEFAULT_CONCURRENCY_LIMIT`: FMP Starter 플랜은 분당 300 요청 제한. 40 이상으로 올리면 rate limit 위험
- `FAILURE_THRESHOLD`: 0.5 이상 실패 시 전체 작업 중단. 낮추면 더 엄격한 품질 관리
- `MACD_FAST_PERIOD`, `MACD_SLOW_PERIOD`, `MACD_SIGNAL_PERIOD`: 보편적인 MACD 설정(12/26/9). 변경 시 `min_required` 데이터 수도 함께 고려
- `RETRY_BASE_DELAY`: exponential backoff 기본 대기 시간. 1초 → 2초 → 4초로 증가

### 2. DynamoDB Integration (lines 85-122)

**Function:** `scan_dynamodb_tickers()`

**역할:** DynamoDB 테이블에서 모든 티커 심볼 조회

**중요 로직:**
- `LastEvaluatedKey` 기반 페이지네이션 (1MB 제한 대응)
- `symbol` 속성만 추출하여 메모리 효율성 확보

**수정 가이드:**
```python
# 특정 조건으로 필터링하려면:
response = table.scan(
    FilterExpression=Attr('marketCap').gt(1000000000)  # 10억 이상만
)

# 추가 속성이 필요하면:
tickers.append({
    'symbol': item['symbol'],
    'sector': item.get('sector', 'Unknown')
})
```

### 3. FMP API Integration (lines 124-232)

**Function:** `fetch_historical_data()`

**역할:** FMP API에서 히스토리컬 데이터 조회 (재시도 로직 포함)

**핵심 메커니즘:**
1. **Semaphore 기반 동시성 제어**: 40개 동시 요청으로 제한
2. **Exponential Backoff**: 1초 → 2초 → 4초 간격으로 재시도
3. **타임아웃**: 30초 per 요청

**API 엔드포인트:**
```
GET https://financialmodelingprep.com/stable/historical-price-eod/full
Query params: symbol, from, to, apikey
```

**응답 구조:**
```json
{
  "symbol": "AAPL",
  "historical": [
    {"date": "2026-02-02", "close": 150.0, "open": 148.5, ...},
    {"date": "2026-02-01", "close": 149.5, ...}
  ]
}
```

**수정 시 주의사항:**
- FMP API 플랜별 제한: Starter (300 req/min), Pro (750 req/min)
- 다른 엔드포인트 사용 시 응답 구조 확인 필수
- `CONCURRENCY_LIMIT` 조정 시 API 플랜 고려

### 4. Moving Average & MACD Analysis (lines 234-496)

**Functions:**
- `calculate_sma()`: 단순 이동평균(SMA) 계산
- `calculate_ema()`: 지수 이동평균(EMA) 시리즈 계산 (MACD 내부에서 사용)
- `calculate_macd()`: MACD Line, Signal Line, Histogram 계산
- `analyze_moving_averages()`: 골든크로스/데드크로스 조건 분석 + MACD 상태 분석

**골든크로스 조건 (모두 충족 필요):**

1. **15일선이 50일선을 상향 돌파**
   ```python
   # 전일: SMA15 ≤ SMA50
   # 당일: SMA15 > SMA50
   golden_cross = (sma_15_prev <= sma_50_prev) and (sma_15_current > sma_50_current)
   ```

2. **현재 가격이 120일선 위에 위치**
   ```python
   above_sma_120 = current_price > sma_120_current
   ```

**데드크로스 조건:**

1. **15일선이 50일선을 하향 돌파**
   ```python
   # 전일: SMA15 >= SMA50
   # 당일: SMA15 < SMA50
   dead_cross = (sma_15_prev >= sma_50_prev) and (sma_15_current < sma_50_current)
   ```

**데이터 정렬:**
- FMP API 응답은 날짜 내림차순 (최신 → 과거)
- `sorted_data[0]` = 가장 최근 거래일
- `close_prices[0]` = 현재 종가

**이동평균 계산 로직:**
```python
# 현재 이동평균: 오늘 포함 최근 N일
sma_15_current = sum(close_prices[:15]) / 15

# 전일 이동평균: 오늘 제외, 어제부터 최근 N일
prev_close_prices = close_prices[1:]  # 첫 번째(오늘) 제외
sma_15_prev = sum(prev_close_prices[:15]) / 15
```

**`meets_all_conditions` 판정:**
- 골든크로스(`golden_cross`) + SMA120 위(`above_sma_120`) 조건만 사용
- 데드크로스(`dead_cross`)는 독립적인 필드로 별도 기록
- MACD 크로스 상태는 `meets_all_conditions`에 포함되지 않으며 독립적인 필드로 별도 기록

**MACD 계산 로직:**

```python
# EMA 계산 (calculate_ema):
# - 입력: 종가 리스트 (최신→과거 순), 기간
# - 내부적으로 시간순(과거→최신)으로 변환 후 계산
# - 초기 EMA = 첫 N일의 SMA
# - 이후: EMA = (가격 - 이전EMA) × 승수 + 이전EMA
# - 승수 = 2 / (기간 + 1)

# MACD 계산 (calculate_macd):
# MACD Line = EMA(12) - EMA(26)
# Signal Line = MACD Line의 EMA(9)
# Histogram = MACD Line - Signal Line
```

**MACD 골든크로스/데드크로스 상태 판별:**

```python
# 골든크로스 상태: 조회일 기준 MACD Line이 Signal Line 위에 위치
macd_golden_cross = macd_current > signal_current

# 데드크로스 상태: 조회일 기준 MACD Line이 Signal Line 아래에 위치
macd_dead_cross = macd_current < signal_current
```

> **참고:** MACD 크로스는 "돌파 시점"이 아닌 조회일 기준 "현재 상태"만 판별합니다. MACD와 Signal이 정확히 같은 경우(`macd_current == signal_current`)에는 골든크로스도 데드크로스도 아닌 상태입니다.

**수정 예시:**

```python
# 다른 기간 추가:
SMA_ULTRA_SHORT_PERIOD = 5
sma_5 = calculate_sma(close_prices, 5)

# 추가 조건 (거래량 증가 등):
if sorted_data[0]['volume'] > sorted_data[1]['volume'] * 1.5:
    result['high_volume'] = True

# MACD 기간 변경 예시:
MACD_FAST_PERIOD = 8
MACD_SLOW_PERIOD = 21
MACD_SIGNAL_PERIOD = 5
```

### 5. Async Batch Processing (lines 498-558)

**Function:** `fetch_all_historical_data()`

**역할:** 모든 티커의 데이터를 병렬로 조회하고 분석

**진행률 로깅:**
- 10%, 25%, 50%, 75%, 100% 시점에 로그 출력
- `asyncio.as_completed()` 사용으로 완료 순서대로 처리

**결과 분류:**
1. `results`: 성공적으로 분석된 티커
2. `failed_tickers`: API 호출 실패
3. `insufficient_data_tickers`: 데이터 부족 (<121일)

### 6. S3 Storage (lines 560-590)

**Function:** `save_results_to_s3()`

**저장 경로:**
```
s3://{bucket}/{prefix}{YYYY-MM-DD}/analysis_result.json
예: s3://my-bucket/stocks/2026-02-02/analysis_result.json
```

**JSON 구조:**
```json
{
  "execution_date": "2026-02-02",
  "total_tickers": 100,
  "analyzed_tickers": 98,
  "failed_tickers": ["TICKER1", "TICKER2"],
  "insufficient_data_tickers": ["TICKER3"],
  "condition_met_count": 5,
  "condition_met_tickers": [
    {
      "ticker": "AAPL",
      "current_price": 150.0,
      "sma_15": 148.5,
      "sma_50": 145.0,
      "sma_120": 140.0,
      "golden_cross": true,
      "above_sma_120": true
    }
  ],
  "dead_cross_count": 3,
  "dead_cross_tickers": [
    {
      "ticker": "TSLA",
      "current_price": 200.0,
      "sma_15": 205.0,
      "sma_50": 210.0,
      "sma_120": 195.0,
      "dead_cross": true,
      "above_sma_120": true
    }
  ],
  "macd_golden_cross_count": 8,
  "macd_golden_cross_tickers": [
    {
      "ticker": "MSFT",
      "current_price": 420.0,
      "macd": 2.5134,
      "macd_signal": 1.8921,
      "macd_histogram": 0.6213,
      "macd_golden_cross": true
    }
  ],
  "macd_dead_cross_count": 12,
  "macd_dead_cross_tickers": [
    {
      "ticker": "NFLX",
      "current_price": 550.0,
      "macd": -1.2345,
      "macd_signal": -0.9876,
      "macd_histogram": -0.2469,
      "macd_dead_cross": true
    }
  ],
  "all_results": [ /* 전체 분석 결과 */ ]
}
```

**수정 예시:**

```python
# Parquet 형식으로 저장:
import pandas as pd
df = pd.DataFrame(results)
buffer = BytesIO()
df.to_parquet(buffer, index=False)
s3_client.put_object(
    Bucket=S3_BUCKET_NAME,
    Key=f"{S3_PREFIX}{execution_date}/analysis.parquet",
    Body=buffer.getvalue()
)

# 여러 파일로 분할 저장:
# 1) 조건 충족 티커만
s3_client.put_object(
    Key=f"{S3_PREFIX}{execution_date}/golden_cross_only.json",
    Body=json.dumps(condition_met_tickers)
)

# 2) 전체 통계
s3_client.put_object(
    Key=f"{S3_PREFIX}{execution_date}/summary.json",
    Body=json.dumps({"total": len(tickers), ...})
)
```

### 7. SQS Integration (lines 592-620)

**Function:** `send_to_sqs()`

**역할:** 분석 결과를 SQS 큐로 전송하여 리포트 생성 Lambda 트리거

**핵심 로직:**
- `SQS_QUEUE_URL` 환경변수가 설정된 경우에만 메시지 전송
- 설정되지 않은 경우 INFO 로그 출력 후 정상 종료 (optional 기능)

**메시지 페이로드:**
```json
{
  "message": "Analysis completed successfully",
  "execution_date": "2026-02-02",
  "total_tickers": 100,
  "analyzed_tickers": 98,
  "failed_tickers_count": 1,
  "insufficient_data_count": 1,
  "condition_met_count": 5,
  "dead_cross_count": 3,
  "macd_golden_cross_count": 8,
  "macd_dead_cross_count": 12,
  "s3_location": "s3://bucket/stocks/2026-02-02/analysis_result.json"
}
```

**수정 예시:**
```python
# 추가 속성 포함
result_message["condition_met_tickers"] = [t["ticker"] for t in condition_met_tickers]

# 메시지 속성 추가 (필터링용)
sqs_client.send_message(
    QueueUrl=SQS_QUEUE_URL,
    MessageBody=json.dumps(message),
    MessageAttributes={
        "Type": {"StringValue": "ANALYSIS_RESULT", "DataType": "String"}
    }
)
```

### 8. Main Handler (lines 622-812)

**Function:** `lambda_handler(event, context)`

**실행 순서:**
1. 환경변수 검증 (`S3_BUCKET_NAME` 필수)
2. SSM에서 FMP API 키 조회
3. DynamoDB에서 티커 목록 조회
4. 비동기 API 호출 및 분석
5. 실패율 검증 (50% 초과 시 에러)
6. S3에 결과 저장
7. SQS로 결과 메시지 전송 (선택적)
8. 요약 정보 반환

**반환 형식:**

성공:
```json
{
  "statusCode": 200,
  "body": {
    "message": "Analysis completed successfully",
    "execution_date": "2026-02-02",
    "total_tickers": 100,
    "analyzed_tickers": 98,
    "failed_tickers_count": 1,
    "insufficient_data_count": 1,
    "condition_met_count": 5,
    "dead_cross_count": 3,
    "macd_golden_cross_count": 8,
    "macd_dead_cross_count": 12,
    "s3_location": "s3://bucket/stocks/2026-02-02/analysis_result.json"
  }
}
```

실패:
```json
{
  "statusCode": 500,
  "body": {
    "message": "Analysis failed",
    "error": "Failure rate 60.0% exceeds threshold 50.0%",
    "execution_date": "2026-02-02"
  }
}
```

## Environment Variables

| 변수 | 필수 | 기본값 | 설명 |
|------|------|--------|------|
| `S3_BUCKET_NAME` | ✅ | - | 결과 저장 S3 버킷 |
| `DYNAMODB_TABLE_NAME` | ❌ | `choon-mega-cap-tickers` | 티커 목록 DynamoDB 테이블 |
| `S3_PREFIX` | ❌ | `stocks/` | S3 키 프리픽스 |
| `CONCURRENCY_LIMIT` | ❌ | `40` | 동시 API 요청 수 |
| `SQS_QUEUE_URL` | ❌ | - | 리포트 생성 트리거용 SQS 큐 URL |

**설정 예시:**
```bash
S3_BUCKET_NAME=my-stock-analysis-bucket
DYNAMODB_TABLE_NAME=stock-tickers-prod
S3_PREFIX=daily-analysis/
CONCURRENCY_LIMIT=50
SQS_QUEUE_URL=https://sqs.ap-northeast-2.amazonaws.com/123456789012/stock-report-queue
```

## AWS Resources Configuration

### DynamoDB Table

**테이블명:** `choon-mega-cap-tickers`

**스키마:**
- Partition Key: `symbol` (String)
- Attributes: `companyName`, `marketCap`, `sector`, `industry`, `price`, etc.

**용량 모드:** On-Demand 권장 (일일 1회 Scan)

### SSM Parameter Store

**파라미터명:** `/prd/key/fmp`
**타입:** SecureString (암호화)
**값:** FMP API 키 (예: `abc123xyz456`)

**생성 명령:**
```bash
aws ssm put-parameter \
  --name /prd/key/fmp \
  --type SecureString \
  --value "YOUR_FMP_API_KEY"
```

### IAM Role

Lambda 실행 역할에 필요한 정책:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:*:*:*"
    },
    {
      "Effect": "Allow",
      "Action": ["dynamodb:Scan"],
      "Resource": "arn:aws:dynamodb:*:*:table/choon-mega-cap-tickers"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject"],
      "Resource": "arn:aws:s3:::YOUR-BUCKET/stocks/*"
    },
    {
      "Effect": "Allow",
      "Action": ["ssm:GetParameter"],
      "Resource": "arn:aws:ssm:*:*:parameter/prd/key/fmp"
    },
    {
      "Effect": "Allow",
      "Action": ["sqs:SendMessage"],
      "Resource": "arn:aws:sqs:*:*:YOUR-QUEUE-NAME"
    }
  ]
}
```

> **참고:** SQS 권한은 `SQS_QUEUE_URL` 환경변수를 사용하는 경우에만 필요합니다.

### Lambda Configuration

**권장 설정:**
- **Runtime:** Python 3.11 or 3.12
- **Memory:** 1024 MB (512 MB 최소)
- **Timeout:** 5-10 minutes (티커 수에 따라 조정)
- **Ephemeral storage:** 512 MB (기본값)
- **Concurrency:** Unreserved (1개 인스턴스면 충분)

**Layers:** `aiohttp` 라이브러리 포함 필요
```bash
# Layer 생성
mkdir python
pip install aiohttp -t python/
zip -r aiohttp-layer.zip python/
aws lambda publish-layer-version \
  --layer-name aiohttp \
  --zip-file fileb://aiohttp-layer.zip \
  --compatible-runtimes python3.11 python3.12
```

## Error Handling Strategy

### 1. API 호출 실패
- **재시도:** 최대 3회 (exponential backoff: 1s, 2s, 4s)
- **타임아웃:** 30초 per 요청
- **처리:** `failed_tickers` 리스트에 추가하고 계속 진행

### 2. 데이터 부족
- **조건:** 121일 미만의 히스토리컬 데이터
- **처리:** `insufficient_data_tickers` 리스트에 추가
- **로그:** WARNING 레벨로 기록

### 3. 전체 실패율 초과
- **임계값:** 50% 이상 실패
- **처리:** RuntimeError 발생, Lambda 실패 처리
- **목적:** 데이터 품질 보장, CloudWatch 알람 트리거

### 4. Lambda 타임아웃
- **모니터링:** `context.get_remaining_time_in_millis()` 체크
- **임계값:** 10초 미만 남았을 때 WARNING
- **개선:** Timeout 설정 증가 또는 티커 분할 처리

## Development Guidelines

### 코드 수정 시 체크리스트

1. **Type Hints 유지**
   ```python
   # ✅ Good
   def analyze(ticker: str, data: List[Dict[str, Any]]) -> Dict[str, Any]:

   # ❌ Bad
   def analyze(ticker, data):
   ```

2. **Magic Numbers 금지**
   ```python
   # ✅ Good
   RETRY_DELAY = 2.0
   await asyncio.sleep(RETRY_DELAY)

   # ❌ Bad
   await asyncio.sleep(2)
   ```

3. **Google Style Docstrings**
   ```python
   def function_name(param1: str, param2: int) -> bool:
       """
       Brief description.

       Args:
           param1: Description of param1
           param2: Description of param2

       Returns:
           Description of return value

       Raises:
           ValueError: When invalid input
       """
   ```

4. **로깅 레벨 준수**
   - `INFO`: 정상 실행 흐름 (티커 수, 진행률, 완료 요약)
   - `WARNING`: 개별 실패, 재시도 (API 에러, 데이터 부족)
   - `ERROR`: 전체 실패 (50% 초과 실패율, S3 저장 실패)

5. **에러 핸들링**
   ```python
   # ✅ Good - 구체적 예외
   try:
       response = table.scan()
   except ClientError as e:
       logger.error(f"DynamoDB scan failed: {e}")
       raise RuntimeError(f"Failed to scan: {e}")

   # ❌ Bad - 광범위한 예외
   try:
       response = table.scan()
   except Exception:
       pass
   ```

### 일반적인 수정 시나리오

#### 1. 분석 조건 변경

> **참고:** 데드크로스 감지는 이미 구현되어 있습니다. `analyze_moving_averages()` 함수에서 `dead_cross` 필드로 결과를 반환하며, `lambda_handler()`에서 `dead_cross_tickers`로 별도 집계됩니다.

> **참고:** MACD 골든크로스/데드크로스 상태 감지도 이미 구현되어 있습니다. `analyze_moving_averages()` 함수에서 `macd_golden_cross`, `macd_dead_cross` 필드로 조회일 기준 현재 상태를 반환하며, `lambda_handler()`에서 `macd_golden_cross_tickers`, `macd_dead_cross_tickers`로 별도 집계됩니다.

**예: 데드크로스를 meets_all_conditions 판정에 포함하려면**
```python
# 현재: 골든크로스 + SMA120 위 조건만 사용
result["meets_all_conditions"] = golden_cross and above_sma_120

# 변경: 데드크로스도 포함하려면
result["meets_all_conditions"] = (golden_cross or dead_cross) and above_sma_120
```

#### 2. 추가 기술 지표

**예: RSI (Relative Strength Index) 추가**
```python
def calculate_rsi(prices: List[float], period: int = 14) -> Optional[float]:
    if len(prices) < period + 1:
        return None

    gains = []
    losses = []

    for i in range(1, period + 1):
        change = prices[i-1] - prices[i]
        if change > 0:
            gains.append(change)
            losses.append(0)
        else:
            gains.append(0)
            losses.append(abs(change))

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100

    rs = avg_gain / avg_loss
    rsi = 100 - (100 / (1 + rs))

    return rsi

# analyze_moving_averages()에서 호출
rsi = calculate_rsi(close_prices)
result["rsi"] = round(rsi, 2) if rsi else None
```

#### 3. 알림 기능 추가

**예: SNS를 통한 골든크로스 알림**
```python
import boto3

sns_client = boto3.client('sns')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN')

def send_notification(condition_met_tickers: List[Dict]) -> None:
    if not condition_met_tickers or not SNS_TOPIC_ARN:
        return

    message = f"골든크로스 감지: {len(condition_met_tickers)}개 종목\n\n"

    for ticker_data in condition_met_tickers[:5]:  # 상위 5개만
        message += (
            f"- {ticker_data['ticker']}: "
            f"${ticker_data['current_price']:.2f}\n"
        )

    sns_client.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject='[주식분석] 골든크로스 감지 알림',
        Message=message
    )

# lambda_handler()에서 호출
send_notification(condition_met_tickers)
```

#### 4. 백테스팅 데이터 추가

**예: 골든크로스 이후 수익률 추적**
```python
# analyze_moving_averages() 수정
def analyze_with_forward_returns(
    ticker: str,
    historical_data: List[Dict[str, Any]],
    forward_days: int = 30
) -> Dict[str, Any]:
    result = analyze_moving_averages(ticker, historical_data)

    if result["meets_all_conditions"] and len(historical_data) > forward_days:
        current_price = result["current_price"]
        future_price = float(historical_data[forward_days]["close"])

        result["forward_return"] = ((future_price - current_price) / current_price) * 100
        result["forward_days"] = forward_days

    return result
```

#### 5. 다중 시장 지원

**예: 한국 주식 추가**
```python
# Constants에 추가
MARKET_EXCHANGES = {
    'US': 'https://financialmodelingprep.com/api/v3',
    'KR': 'https://api.finance.naver.com'  # 예시
}

# DynamoDB에서 exchange 속성 조회
def scan_dynamodb_tickers() -> List[Dict[str, str]]:
    # ...
    for item in response.get("Items", []):
        tickers.append({
            'symbol': item['symbol'],
            'exchange': item.get('exchange', 'US')
        })
    return tickers

# API 호출 시 exchange별 분기
async def fetch_historical_data(..., exchange: str):
    base_url = MARKET_EXCHANGES.get(exchange, MARKET_EXCHANGES['US'])
    # ...
```

## Testing

### 로컬 테스트

```python
# test_lambda.py
import json
from lambda_function import lambda_handler

# Mock context
class MockContext:
    def get_remaining_time_in_millis(self):
        return 300000  # 5분

# Test event
event = {}
context = MockContext()

# Run
result = lambda_handler(event, context)
print(json.dumps(result, indent=2))
```

### 단위 테스트 예시

```python
# test_analysis.py
import pytest
from lambda_function import calculate_sma, analyze_moving_averages

def test_calculate_sma():
    prices = [100, 110, 105, 115, 120]
    sma = calculate_sma(prices, 3)
    assert sma == pytest.approx((100 + 110 + 105) / 3)

def test_insufficient_data():
    historical_data = [
        {"date": "2026-02-01", "close": 100.0}
    ]
    result = analyze_moving_averages("TEST", historical_data)
    assert "Insufficient data" in result["error"]

def test_golden_cross_detection():
    # 골든크로스 시나리오 생성
    prices = [110] * 15 + [105] * 35 + [100] * 100  # 상승 추세
    historical_data = [
        {"date": f"2026-01-{i:02d}", "close": prices[i]}
        for i in range(len(prices))
    ]
    result = analyze_moving_averages("TEST", historical_data)
    # 조건 검증
    # assert result["golden_cross"] == True  # (데이터에 따라 다름)
```

### AWS SAM 로컬 테스트

```yaml
# template.yaml
AWSTemplateFormatVersion: '2010-09-09'
Transform: AWS::Serverless-2016-10-31

Resources:
  StockAnalyzerFunction:
    Type: AWS::Serverless::Function
    Properties:
      CodeUri: .
      Handler: lambda_function.lambda_handler
      Runtime: python3.11
      Timeout: 600
      Environment:
        Variables:
          S3_BUCKET_NAME: test-bucket
          DYNAMODB_TABLE_NAME: choon-mega-cap-tickers
```

```bash
# 로컬 실행
sam build
sam local invoke StockAnalyzerFunction
```

## Deployment

### 방법 1: AWS CLI

```bash
# 1. 패키지 생성
pip install -r requirements.txt -t package/
cp lambda_function.py package/
cd package
zip -r ../deployment.zip .
cd ..

# 2. Lambda 함수 업데이트
aws lambda update-function-code \
  --function-name choon-stock-ma-crossover-analyzer \
  --zip-file fileb://deployment.zip

# 3. 환경변수 설정
aws lambda update-function-configuration \
  --function-name choon-stock-ma-crossover-analyzer \
  --environment Variables="{
    S3_BUCKET_NAME=my-analysis-bucket,
    CONCURRENCY_LIMIT=40
  }"
```

### 방법 2: AWS SAM

```bash
sam build
sam deploy --guided
```

### 방법 3: Terraform

```hcl
resource "aws_lambda_function" "stock_analyzer" {
  filename         = "deployment.zip"
  function_name    = "choon-stock-ma-crossover-analyzer"
  role            = aws_iam_role.lambda_exec.arn
  handler         = "lambda_function.lambda_handler"
  runtime         = "python3.11"
  timeout         = 600
  memory_size     = 1024

  environment {
    variables = {
      S3_BUCKET_NAME      = "my-analysis-bucket"
      DYNAMODB_TABLE_NAME = "choon-mega-cap-tickers"
      CONCURRENCY_LIMIT   = "40"
      SQS_QUEUE_URL       = aws_sqs_queue.report_queue.url  # 선택적
    }
  }
}
```

## Monitoring & Logging

### CloudWatch Metrics

Lambda 기본 메트릭:
- `Invocations`: 실행 횟수
- `Duration`: 실행 시간
- `Errors`: 에러 발생 횟수
- `Throttles`: Throttle 발생 (동시성 한도 초과)

### Custom Metrics (선택적 구현)

```python
import boto3
cloudwatch = boto3.client('cloudwatch')

# lambda_handler() 끝에 추가
cloudwatch.put_metric_data(
    Namespace='StockAnalysis',
    MetricData=[
        {
            'MetricName': 'GoldenCrossCount',
            'Value': len(condition_met_tickers),
            'Unit': 'Count'
        },
        {
            'MetricName': 'FailureRate',
            'Value': failure_rate * 100,
            'Unit': 'Percent'
        }
    ]
)
```

### CloudWatch Alarms

```bash
# 실패율 50% 초과 시 알림
aws cloudwatch put-metric-alarm \
  --alarm-name StockAnalyzer-HighFailureRate \
  --alarm-description "Stock analyzer failure rate > 50%" \
  --metric-name Errors \
  --namespace AWS/Lambda \
  --statistic Sum \
  --period 300 \
  --evaluation-periods 1 \
  --threshold 1 \
  --comparison-operator GreaterThanThreshold \
  --dimensions Name=FunctionName,Value=choon-stock-ma-crossover-analyzer
```

### Log Insights 쿼리

```sql
-- 골든크로스 감지 티커 조회
fields @timestamp, @message
| filter @message like /Golden cross detected/
| parse @message /Golden cross detected for (?<ticker>\w+)/
| stats count() by ticker

-- 데드크로스 감지 티커 조회
fields @timestamp, @message
| filter @message like /Dead cross detected/
| parse @message /Dead cross detected for (?<ticker>\w+)/
| stats count() by ticker

-- MACD 골든크로스 상태 티커 조회
fields @timestamp, @message
| filter @message like /MACD golden cross detected/
| parse @message /MACD golden cross detected for (?<ticker>\w+)/
| stats count() by ticker

-- MACD 데드크로스 상태 티커 조회
fields @timestamp, @message
| filter @message like /MACD dead cross detected/
| parse @message /MACD dead cross detected for (?<ticker>\w+)/
| stats count() by ticker

-- 실패한 티커 분석
fields @timestamp, @message
| filter @message like /Failed to fetch data/
| parse @message /Failed to fetch data for (?<ticker>\w+): (?<error>.*)/
| stats count() by error

-- 실행 시간 통계
fields @duration
| stats avg(@duration), max(@duration), min(@duration)
```

## Performance Optimization

### 현재 성능
- **100 티커 기준**: 약 2-3분
- **병목 지점**: FMP API 응답 속도 (평균 1-2초/요청)
- **메모리 사용**: ~300MB (1024MB 할당)

### 최적화 방안

1. **Lambda 동시성 증가**
   ```python
   # 더 많은 Lambda 인스턴스로 분산 처리
   # Step Functions로 티커를 청크로 나누어 병렬 실행
   ```

2. **API 캐싱**
   ```python
   # ElastiCache Redis 사용
   import redis

   redis_client = redis.Redis(host='your-redis-endpoint')

   # 캐시 키: ticker:date
   cache_key = f"{ticker}:{date}"
   cached_data = redis_client.get(cache_key)

   if cached_data:
       return json.loads(cached_data)

   # API 호출 후 캐싱 (1일 TTL)
   redis_client.setex(cache_key, 86400, json.dumps(data))
   ```

3. **DynamoDB Streams + Incremental Update**
   ```python
   # 새로 추가된 티커만 분석
   # 기존 결과는 S3에서 로드하여 병합
   ```

## Troubleshooting

### 자주 발생하는 이슈

#### 1. "Failure rate X% exceeds threshold 50%"
**원인:**
- FMP API 장애 또는 rate limit
- 잘못된 API 키
- 네트워크 연결 문제

**해결:**
```bash
# API 키 확인
aws ssm get-parameter --name /prd/key/fmp --with-decryption

# API 상태 확인
curl "https://financialmodelingprep.com/api/v3/quote/AAPL?apikey=YOUR_KEY"

# CONCURRENCY_LIMIT 낮추기 (rate limit 의심 시)
aws lambda update-function-configuration \
  --function-name choon-stock-ma-crossover-analyzer \
  --environment Variables="{...,CONCURRENCY_LIMIT=20}"
```

#### 2. "Task timed out after X seconds"
**원인:**
- 티커 수가 많음
- API 응답이 느림
- Lambda timeout 설정이 짧음

**해결:**
```bash
# Timeout 증가 (최대 15분)
aws lambda update-function-configuration \
  --function-name choon-stock-ma-crossover-analyzer \
  --timeout 900

# 또는 티커를 배치로 나누어 처리
```

#### 3. "S3 upload failed: Access Denied"
**원인:** Lambda 실행 역할에 S3 권한 없음

**해결:**
```json
{
  "Effect": "Allow",
  "Action": ["s3:PutObject"],
  "Resource": "arn:aws:s3:::YOUR-BUCKET/*"
}
```

#### 4. 메모리 부족
**원인:** 너무 많은 데이터를 메모리에 적재

**해결:**
```bash
# 메모리 증가
aws lambda update-function-configuration \
  --function-name choon-stock-ma-crossover-analyzer \
  --memory-size 2048

# 또는 코드 최적화: 전체 결과 저장 안 함
# all_results 제거하고 condition_met_tickers만 저장
```

## Security Considerations

1. **API 키 관리**
   - ✅ SSM Parameter Store에 암호화 저장
   - ❌ 코드나 환경변수에 직접 입력 금지

2. **IAM 최소 권한 원칙**
   ```json
   // 특정 테이블, 버킷, 큐만 접근
   "Resource": [
     "arn:aws:dynamodb:*:*:table/choon-mega-cap-tickers",
     "arn:aws:s3:::my-bucket/stocks/*",
     "arn:aws:sqs:*:*:my-report-queue"
   ]
   ```

3. **S3 버킷 암호화**
   ```bash
   # 버킷 기본 암호화 활성화
   aws s3api put-bucket-encryption \
     --bucket my-analysis-bucket \
     --server-side-encryption-configuration '{
       "Rules": [{
         "ApplyServerSideEncryptionByDefault": {
           "SSEAlgorithm": "AES256"
         }
       }]
     }'
   ```

4. **VPC 격리 (선택적)**
   ```python
   # Lambda를 VPC 내부에 배치하여 외부 접근 차단
   # NAT Gateway 필요 (FMP API 호출을 위해)
   ```

## Version History

- **v1.3.0** (2026-02-03): SQS 통합 추가
  - `send_to_sqs()` 함수 추가: 분석 결과를 SQS 큐로 전송
  - `SQS_QUEUE_URL` 환경변수 추가 (선택적)
  - `sqs_client` AWS 클라이언트 초기화 추가
  - Lambda 실행 완료 후 SQS로 결과 메시지 전송 (리포트 생성 트리거)
  - IAM 권한에 `sqs:SendMessage` 추가 필요

- **v1.2.0** (2026-02-03): MACD 골든크로스/데드크로스 상태 감지 추가
  - `calculate_ema()` 함수 추가: EMA 시리즈 계산 (MACD 내부 사용)
  - `calculate_macd()` 함수 추가: MACD Line(EMA12-EMA26), Signal Line(EMA9 of MACD), Histogram 계산
  - `analyze_moving_averages()`에 MACD 상태 판별 로직 추가 (조회일 기준 현재 상태)
  - 상수 추가: `MACD_FAST_PERIOD=12`, `MACD_SLOW_PERIOD=26`, `MACD_SIGNAL_PERIOD=9`
  - S3 결과 JSON에 `macd_golden_cross_count`, `macd_golden_cross_tickers`, `macd_dead_cross_count`, `macd_dead_cross_tickers` 필드 추가
  - 각 티커 결과에 `macd`, `macd_signal`, `macd_histogram`, `macd_golden_cross`, `macd_dead_cross` 필드 추가
  - Lambda 응답에 `macd_golden_cross_count`, `macd_dead_cross_count` 포함

- **v1.1.0** (2026-02-03): 데드크로스 감지 추가
  - `analyze_moving_averages()`에 데드크로스 판별 로직 추가
  - S3 결과 JSON에 `dead_cross_count`, `dead_cross_tickers` 필드 추가
  - Lambda 응답에 `dead_cross_count` 포함
  - 데드크로스 감지 시 INFO 로그 출력

- **v1.0.0** (2026-02-02): 초기 구현
  - DynamoDB 티커 조회
  - FMP API 통합
  - 15/50/120일 이동평균 골든크로스 분석
  - S3 결과 저장
  - 재시도 로직 및 에러 핸들링

## Future Enhancements

- [ ] 실시간 알림 (SNS/Slack)
- [ ] 백테스팅 결과 포함
- [ ] 다중 시장 지원 (한국, 일본 등)
- [x] MACD(12/26/9) 골든크로스/데드크로스 상태 감지
- [x] SQS 통합 (리포트 생성 트리거)
- [ ] 추가 기술 지표 (RSI, Bollinger Bands)
- [ ] 데이터 시각화 대시보드
- [ ] Step Functions를 통한 워크플로우 자동화
- [ ] EventBridge로 일일 자동 실행 스케줄링

## References

- [FMP API Documentation](https://site.financialmodelingprep.com/developer/docs)
- [AWS Lambda Best Practices](https://docs.aws.amazon.com/lambda/latest/dg/best-practices.html)
- [Python asyncio Documentation](https://docs.python.org/3/library/asyncio.html)
- [Moving Average Technical Analysis](https://www.investopedia.com/terms/m/movingaverage.asp)

---

**Last Updated:** 2026-02-03
**Maintainer:** AWS Lambda - Stock Analysis Team
