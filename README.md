# choon-stock-ma-crossover-analyzer

주식 이동평균선 크로스오버를 분석하는 AWS Lambda 함수입니다.

## 개요

DynamoDB에 저장된 종목 리스트를 기반으로 FMP API에서 과거 주가 데이터를 수집하고, 이동평균선 교차(골든크로스/데드크로스) 및 MACD 시그널을 분석하여 결과를 S3에 저장합니다.

## 처리 흐름

1. **SSM Parameter Store**에서 FMP API 키 조회
2. **DynamoDB** 테이블에서 종목 티커 리스트 스캔
3. **FMP API**에서 과거 180일 주가 데이터를 비동기로 병렬 수집
4. 이동평균선(SMA) 및 MACD 지표 계산
5. 골든크로스 / 데드크로스 조건 판별
6. 분석 결과를 **S3**에 JSON으로 저장
7. **SQS**로 완료 메시지 전송 (리포트 생성 트리거)

## 기술 지표

### SMA (단순이동평균)
| 지표 | 기간 |
|------|------|
| 단기 | 15일 |
| 중기 | 50일 |
| 장기 | 120일 |

### 크로스오버 조건
- **골든크로스**: SMA15가 SMA50을 상향 돌파 (전일 SMA15 <= SMA50, 당일 SMA15 > SMA50)
- **데드크로스**: SMA15가 SMA50을 하향 돌파 (전일 SMA15 >= SMA50, 당일 SMA15 < SMA50)
- **전체 조건 충족** (`meets_all_conditions`): 골든크로스 + 현재가 > SMA120

### MACD
| 파라미터 | 값 |
|----------|-----|
| Fast EMA | 12일 |
| Slow EMA | 26일 |
| Signal | 9일 |

- **MACD 골든크로스**: MACD 라인 > 시그널 라인
- **MACD 데드크로스**: MACD 라인 < 시그널 라인

## AWS 리소스

| 서비스 | 용도 |
|--------|------|
| DynamoDB | 종목 티커 리스트 저장 |
| SSM Parameter Store | FMP API 키 관리 (`/prd/key/fmp`) |
| S3 | 분석 결과 JSON 저장 |
| SQS (FIFO) | 리포트 생성 Lambda 트리거 |

## 환경 변수

| 변수명 | 설명 | 기본값 |
|--------|------|--------|
| `DYNAMODB_TABLE_NAME` | 티커 리스트 DynamoDB 테이블명 | `choon-mega-cap-tickers` |
| `S3_BUCKET_NAME` | 결과 저장 S3 버킷명 | (필수) |
| `S3_PREFIX` | S3 키 접두사 | `stocks/` |
| `CONCURRENCY_LIMIT` | API 동시 호출 수 제한 | `40` |
| `SQS_QUEUE_URL` | SQS FIFO 큐 URL | (미설정 시 전송 생략) |

## S3 출력 경로

```
s3://{S3_BUCKET_NAME}/stocks/{YYYY-MM-DD}/analysis_result.json
```

## 빌드 및 배포

### Docker 빌드 (ARM64)

```bash
docker build --platform linux/arm64 -t choon-stock-analyzer .
```

### ECR 푸시

```bash
aws ecr get-login-password --region ap-northeast-2 | docker login --username AWS --password-stdin {ACCOUNT_ID}.dkr.ecr.ap-northeast-2.amazonaws.com

docker tag choon-stock-analyzer:latest {ACCOUNT_ID}.dkr.ecr.ap-northeast-2.amazonaws.com/choon-stock-analyzer:latest

docker push {ACCOUNT_ID}.dkr.ecr.ap-northeast-2.amazonaws.com/choon-stock-analyzer:latest
```

## 프로젝트 구조

```
.
├── Dockerfile            # Lambda 컨테이너 이미지 (ARM64)
├── lambda_function.py    # Lambda 핸들러 및 분석 로직
├── requirements.txt      # Python 의존성
└── README.md
```
