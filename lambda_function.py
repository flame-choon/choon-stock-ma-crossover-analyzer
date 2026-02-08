"""
Lambda function for analyzing stock moving average crossovers.

This function:
1. Retrieves stock ticker list from DynamoDB
2. Fetches historical price data from FMP API
3. Calculates moving averages (15-day, 50-day, 120-day)
4. Identifies golden cross conditions
5. Saves results to S3
"""
import uuid
import asyncio
import json
import logging
import os
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import boto3
from botocore.exceptions import ClientError

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Constants
DEFAULT_DYNAMODB_TABLE = "choon-mega-cap-tickers"
DEFAULT_S3_PREFIX = "stocks/"
DEFAULT_CONCURRENCY_LIMIT = 40
HISTORICAL_DAYS_LOOKBACK = 180
SMA_SHORT_PERIOD = 15
SMA_MEDIUM_PERIOD = 50
SMA_LONG_PERIOD = 120
MACD_FAST_PERIOD = 12
MACD_SLOW_PERIOD = 26
MACD_SIGNAL_PERIOD = 9
MAX_RETRIES = 3
RETRY_BASE_DELAY = 1.0
FMP_API_BASE_URL = "https://financialmodelingprep.com/stable"
FAILURE_THRESHOLD = 0.5
TIMEOUT_BUFFER_SECONDS = 10
SSM_PARAMETER_NAME = "/prd/key/fmp"

# Environment variables
DYNAMODB_TABLE_NAME = os.environ.get("DYNAMODB_TABLE_NAME", DEFAULT_DYNAMODB_TABLE)
S3_BUCKET_NAME = os.environ.get("S3_BUCKET_NAME", "")
S3_PREFIX = os.environ.get("S3_PREFIX", DEFAULT_S3_PREFIX)
CONCURRENCY_LIMIT = int(os.environ.get("CONCURRENCY_LIMIT", DEFAULT_CONCURRENCY_LIMIT))
SQS_QUEUE_URL = os.environ.get("SQS_QUEUE_URL", "")

# Initialize AWS clients (outside handler for cold start optimization)
dynamodb = boto3.resource("dynamodb")
s3_client = boto3.client("s3")
ssm_client = boto3.client("ssm")
sqs_client = boto3.client("sqs")


def get_fmp_api_key() -> str:
    """
    Retrieve FMP API key from AWS Systems Manager Parameter Store.

    Returns:
        str: FMP API key

    Raises:
        RuntimeError: If API key cannot be retrieved
    """
    try:
        response = ssm_client.get_parameter(
            Name=SSM_PARAMETER_NAME,
            WithDecryption=True
        )
        api_key = response["Parameter"]["Value"]

        if not api_key:
            raise RuntimeError("FMP API key is empty")

        return api_key
    except ClientError as e:
        logger.error(f"Failed to retrieve FMP API key from SSM: {e}")
        raise RuntimeError(f"Cannot retrieve FMP API key: {e}")


def scan_dynamodb_tickers() -> List[str]:
    """
    Scan DynamoDB table to retrieve all stock tickers with pagination.

    Returns:
        List[str]: List of stock ticker symbols

    Raises:
        RuntimeError: If DynamoDB scan fails
    """
    table = dynamodb.Table(DYNAMODB_TABLE_NAME)
    tickers = []
    last_evaluated_key = None

    try:
        while True:
            scan_kwargs = {}
            if last_evaluated_key:
                scan_kwargs["ExclusiveStartKey"] = last_evaluated_key

            response = table.scan(**scan_kwargs)

            for item in response.get("Items", []):
                if "symbol" in item:
                    tickers.append(item["symbol"])

            last_evaluated_key = response.get("LastEvaluatedKey")

            if not last_evaluated_key:
                break

        logger.info(f"Retrieved {len(tickers)} tickers from DynamoDB table '{DYNAMODB_TABLE_NAME}'")
        return tickers

    except ClientError as e:
        logger.error(f"DynamoDB scan failed: {e}")
        raise RuntimeError(f"Failed to scan DynamoDB: {e}")


async def fetch_historical_data(
    session: aiohttp.ClientSession,
    ticker: str,
    api_key: str,
    semaphore: asyncio.Semaphore
) -> Tuple[str, Optional[List[Dict[str, Any]]], Optional[str]]:
    """
    Fetch historical price data for a ticker from FMP API with retry logic.

    Args:
        session: aiohttp ClientSession for making HTTP requests
        ticker: Stock ticker symbol
        api_key: FMP API key
        semaphore: Semaphore for concurrency control

    Returns:
        Tuple of (ticker, historical_data, error_message)
        - ticker: Stock symbol
        - historical_data: List of price data dictionaries or None if failed
        - error_message: Error description or None if successful
    """
    async with semaphore:
        # Calculate date range
        end_date = datetime.now()
        start_date = end_date - timedelta(days=HISTORICAL_DAYS_LOOKBACK)

        # FMP API 최신 엔드포인트: historical-price-eod/full (2026년 기준)
        # Returns: {"symbol": "AAPL", "historical": [{"date": "2026-02-02", "close": 151.8, "open": 150.25, ...}, ...]}
        url = f"{FMP_API_BASE_URL}/historical-price-eod/full"
        params = {
            "symbol": ticker,
            "from": start_date.strftime("%Y-%m-%d"),
            "to": end_date.strftime("%Y-%m-%d"),
            "apikey": api_key
        }

        for attempt in range(MAX_RETRIES):
            try:
                async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=30)) as response:
                    if response.status == 200:
                        data = await response.json()

                        # 새 API는 직접 배열을 반환하거나 {"historical": [...]} 형식
                        # 두 가지 형식 모두 지원
                        if isinstance(data, list):
                            historical = data
                        elif isinstance(data, dict):
                            historical = data.get("historical", data.get("data", []))
                        else:
                            return ticker, None, "Invalid API response format"

                        if not historical:
                            return ticker, None, "No historical data available"

                        return ticker, historical, None
                    else:
                        # 에러 응답 본문 읽기
                        try:
                            error_body = await response.text()
                            logger.error(
                                f"API error for {ticker} - "
                                f"Status: {response.status}, "
                                f"URL: {url}, "
                                f"Response: {error_body[:500]}"  # 처음 500자만
                            )
                        except Exception:
                            logger.error(f"API error for {ticker} - Status: {response.status}, URL: {url}")

                        error_msg = f"HTTP {response.status}"

                        # 4xx 클라이언트 에러는 재시도하지 않음 (특히 401, 403)
                        if 400 <= response.status < 500:
                            logger.error(
                                f"Client error {response.status} for {ticker} - "
                                f"API key or request issue. Not retrying."
                            )
                            return ticker, None, error_msg

                        # 5xx 서버 에러나 기타 에러는 재시도
                        if attempt < MAX_RETRIES - 1:
                            delay = RETRY_BASE_DELAY * (2 ** attempt)
                            logger.warning(
                                f"Retry {attempt + 1}/{MAX_RETRIES} for {ticker} "
                                f"after {delay}s (status: {response.status})"
                            )
                            await asyncio.sleep(delay)
                        else:
                            return ticker, None, error_msg

            except asyncio.TimeoutError:
                error_msg = "Request timeout"
                if attempt < MAX_RETRIES - 1:
                    delay = RETRY_BASE_DELAY * (2 ** attempt)
                    logger.warning(f"Retry {attempt + 1}/{MAX_RETRIES} for {ticker} after {delay}s (timeout)")
                    await asyncio.sleep(delay)
                else:
                    return ticker, None, error_msg

            except Exception as e:
                error_msg = str(e)
                if attempt < MAX_RETRIES - 1:
                    delay = RETRY_BASE_DELAY * (2 ** attempt)
                    logger.warning(f"Retry {attempt + 1}/{MAX_RETRIES} for {ticker} after {delay}s (error: {e})")
                    await asyncio.sleep(delay)
                else:
                    return ticker, None, error_msg

        return ticker, None, "Max retries exceeded"


def calculate_sma(prices: List[float], period: int) -> Optional[float]:
    """
    Calculate Simple Moving Average.

    Args:
        prices: List of closing prices (most recent first)
        period: Number of days for moving average

    Returns:
        float: Moving average value or None if insufficient data
    """
    if len(prices) < period:
        return None

    return sum(prices[:period]) / period


def calculate_ema(prices: List[float], period: int) -> Optional[List[float]]:
    """
    Calculate Exponential Moving Average series.

    Args:
        prices: List of closing prices (most recent first, will be reversed internally)
        period: Number of days for EMA

    Returns:
        List[float]: EMA values in chronological order (oldest first), or None if insufficient data
    """
    if len(prices) < period:
        return None

    # Reverse to chronological order (oldest first) for EMA calculation
    chronological_prices = list(reversed(prices))

    multiplier = 2 / (period + 1)

    # Initial EMA is SMA of first `period` prices
    ema_values = []
    initial_sma = sum(chronological_prices[:period]) / period
    ema_values.append(initial_sma)

    for price in chronological_prices[period:]:
        ema = (price - ema_values[-1]) * multiplier + ema_values[-1]
        ema_values.append(ema)

    return ema_values


def calculate_macd(
    prices: List[float],
    fast_period: int = MACD_FAST_PERIOD,
    slow_period: int = MACD_SLOW_PERIOD,
    signal_period: int = MACD_SIGNAL_PERIOD
) -> Optional[Dict[str, float]]:
    """
    Calculate MACD (Moving Average Convergence Divergence) values.

    MACD Line = EMA(fast_period) - EMA(slow_period)
    Signal Line = EMA(signal_period) of MACD Line
    Histogram = MACD Line - Signal Line

    Args:
        prices: List of closing prices (most recent first)
        fast_period: Fast EMA period (default: 12)
        slow_period: Slow EMA period (default: 26)
        signal_period: Signal EMA period (default: 9)

    Returns:
        Dict with current/previous MACD and signal values, or None if insufficient data
    """
    min_required = slow_period + signal_period
    if len(prices) < min_required:
        return None

    ema_fast = calculate_ema(prices, fast_period)
    ema_slow = calculate_ema(prices, slow_period)

    if ema_fast is None or ema_slow is None:
        return None

    # Align lengths: EMA slow starts later, so trim EMA fast to match
    offset = slow_period - fast_period
    ema_fast_aligned = ema_fast[offset:]

    # MACD line = EMA fast - EMA slow (both in chronological order)
    macd_line = [f - s for f, s in zip(ema_fast_aligned, ema_slow)]

    if len(macd_line) < signal_period:
        return None

    # Signal line = EMA of MACD line
    signal_multiplier = 2 / (signal_period + 1)
    signal_values = []
    initial_signal = sum(macd_line[:signal_period]) / signal_period
    signal_values.append(initial_signal)

    for macd_val in macd_line[signal_period:]:
        signal = (macd_val - signal_values[-1]) * signal_multiplier + signal_values[-1]
        signal_values.append(signal)

    # Current values (last element = most recent)
    macd_current = macd_line[-1]
    signal_current = signal_values[-1]
    histogram_current = macd_current - signal_current

    # Previous values (second to last)
    macd_prev = macd_line[-2]
    signal_prev = signal_values[-2]
    histogram_prev = macd_prev - signal_prev

    return {
        "macd_current": macd_current,
        "macd_prev": macd_prev,
        "signal_current": signal_current,
        "signal_prev": signal_prev,
        "histogram_current": histogram_current,
        "histogram_prev": histogram_prev,
    }


def analyze_moving_averages(ticker: str, historical_data: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    이동평균을 분석하고 골든 크로스 및 데드 크로스 조건을 감지합니다.

    매개변수(Args) :
        ticker: 주식 티커 기호
        historical_data: 과거 가격 데이터 목록 (날짜 기준 내림차순 정렬)

    반환값 (Returns) :
        다음 키를 포함하는 분석 결과 딕셔너리 :
            - ticker: 주식 티커 기호
            - date: 가장 최근 거래일
            - current_price: 최근 종가
            - sma_15, sma_50, sma_120: 현재 15일, 50일, 120일 이동평균값
            - prev_sma_15, prev_sma_50: 이전 거래일의 15일, 50일 이동평균값
            - golden_cross: SMA15가 SMA50을 상향 돌파했는지 여부
            - dead_cross: SMA15가 SMA50을 하향 돌파했는지 여부
            - above_sma_120: 현재 가격이 SMA120 위에 있는지 여부
            - meets_all_conditions: 골든크로스 모든 조건을 충족하는지 여부
            - error: 분석 실패 시 에러 메시지
    """
    result = {
        "ticker": ticker,
        "date": None,
        "current_price": None,
        "sma_15": None,
        "sma_50": None,
        "sma_120": None,
        "prev_sma_15": None,
        "prev_sma_50": None,
        "golden_cross": False,
        "dead_cross": False,
        "above_sma_120": False,
        "meets_all_conditions": False,
        "macd": None,
        "macd_signal": None,
        "macd_histogram": None,
        "macd_golden_cross": False,
        "macd_dead_cross": False,
        "error": None
    }

    # Check if we have enough data
    if len(historical_data) < SMA_LONG_PERIOD + 1:
        result["error"] = f"Insufficient data: {len(historical_data)} days (need {SMA_LONG_PERIOD + 1})"
        return result

    # Sort by date descending (most recent first) if not already
    sorted_data = sorted(historical_data, key=lambda x: x["date"], reverse=True)

    # Extract closing prices
    close_prices = [float(item["close"]) for item in sorted_data]

    # Get current date and price
    result["date"] = sorted_data[0]["date"]
    result["current_price"] = close_prices[0]

    # Calculate current moving averages (using most recent data)
    sma_15_current = calculate_sma(close_prices, SMA_SHORT_PERIOD)
    sma_50_current = calculate_sma(close_prices, SMA_MEDIUM_PERIOD)
    sma_120_current = calculate_sma(close_prices, SMA_LONG_PERIOD)

    # Calculate previous day moving averages (excluding most recent day)
    prev_close_prices = close_prices[1:]
    sma_15_prev = calculate_sma(prev_close_prices, SMA_SHORT_PERIOD)
    sma_50_prev = calculate_sma(prev_close_prices, SMA_MEDIUM_PERIOD)

    if None in [sma_15_current, sma_50_current, sma_120_current, sma_15_prev, sma_50_prev]:
        result["error"] = "Failed to calculate moving averages"
        return result

    result["sma_15"] = round(sma_15_current, 2)
    result["sma_50"] = round(sma_50_current, 2)
    result["sma_120"] = round(sma_120_current, 2)
    result["prev_sma_15"] = round(sma_15_prev, 2)
    result["prev_sma_50"] = round(sma_50_prev, 2)

    # Check golden cross condition: SMA15 crosses above SMA50
    # Previous: SMA15 <= SMA50, Current: SMA15 > SMA50
    golden_cross = (sma_15_prev <= sma_50_prev) and (sma_15_current > sma_50_current)
    result["golden_cross"] = golden_cross

    # Check dead cross condition: SMA15 crosses below SMA50
    # Previous: SMA15 >= SMA50, Current: SMA15 < SMA50
    dead_cross = (sma_15_prev >= sma_50_prev) and (sma_15_current < sma_50_current)
    result["dead_cross"] = dead_cross

    # Check if current price is above SMA120
    above_sma_120 = close_prices[0] > sma_120_current
    result["above_sma_120"] = above_sma_120

    # Both conditions must be met (golden cross + above SMA120)
    result["meets_all_conditions"] = golden_cross and above_sma_120

    # MACD analysis
    macd_data = calculate_macd(close_prices)
    if macd_data is not None:
        result["macd"] = round(macd_data["macd_current"], 4)
        result["macd_signal"] = round(macd_data["signal_current"], 4)
        result["macd_histogram"] = round(macd_data["histogram_current"], 4)

        # MACD Golden Cross state: MACD line is above Signal line
        macd_golden_cross = macd_data["macd_current"] > macd_data["signal_current"]
        result["macd_golden_cross"] = macd_golden_cross

        # MACD Dead Cross state: MACD line is below Signal line
        macd_dead_cross = macd_data["macd_current"] < macd_data["signal_current"]
        result["macd_dead_cross"] = macd_dead_cross

        if macd_golden_cross:
            logger.info(
                f"MACD golden cross detected for {ticker}: "
                f"MACD={result['macd']}, Signal={result['macd_signal']}, "
                f"Histogram={result['macd_histogram']}"
            )

        if macd_dead_cross:
            logger.info(
                f"MACD dead cross detected for {ticker}: "
                f"MACD={result['macd']}, Signal={result['macd_signal']}, "
                f"Histogram={result['macd_histogram']}"
            )

    if result["meets_all_conditions"]:
        logger.info(
            f"Golden cross detected for {ticker}: "
            f"Price=${result['current_price']:.2f}, "
            f"SMA15={result['sma_15']:.2f}, "
            f"SMA50={result['sma_50']:.2f}, "
            f"SMA120={result['sma_120']:.2f}"
        )

    if dead_cross:
        logger.info(
            f"Dead cross detected for {ticker}: "
            f"Price=${result['current_price']:.2f}, "
            f"SMA15={result['sma_15']:.2f}, "
            f"SMA50={result['sma_50']:.2f}, "
            f"SMA120={result['sma_120']:.2f}"
        )

    return result


async def fetch_all_historical_data(
    tickers: List[str],
    api_key: str
) -> Tuple[List[Dict[str, Any]], List[str], List[str]]:
    """
    Fetch historical data for all tickers concurrently.

    Args:
        tickers: List of stock ticker symbols
        api_key: FMP API key

    Returns:
        Tuple of (successful_results, failed_tickers, insufficient_data_tickers)
    """
    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)

    async with aiohttp.ClientSession() as session:
        tasks = [
            fetch_historical_data(session, ticker, api_key, semaphore)
            for ticker in tickers
        ]

        total = len(tasks)
        results = []
        failed_tickers = []
        insufficient_data_tickers = []

        for i, coro in enumerate(asyncio.as_completed(tasks), 1):
            ticker, historical_data, error = await coro

            if error:
                logger.warning(f"Failed to fetch data for {ticker}: {error}")
                failed_tickers.append(ticker)
            elif historical_data:
                analysis_result = analyze_moving_averages(ticker, historical_data)

                if analysis_result.get("error"):
                    if "Insufficient data" in analysis_result["error"]:
                        insufficient_data_tickers.append(ticker)
                        logger.warning(f"Insufficient data for {ticker}: {analysis_result['error']}")
                    else:
                        failed_tickers.append(ticker)
                        logger.warning(f"Analysis failed for {ticker}: {analysis_result['error']}")
                else:
                    results.append(analysis_result)

            # Log progress at key milestones
            progress = (i / total) * 100
            if progress >= 10 and (i - 1) / total * 100 < 10:
                logger.info(f"Progress: 10% ({i}/{total})")
            elif progress >= 25 and (i - 1) / total * 100 < 25:
                logger.info(f"Progress: 25% ({i}/{total})")
            elif progress >= 50 and (i - 1) / total * 100 < 50:
                logger.info(f"Progress: 50% ({i}/{total})")
            elif progress >= 75 and (i - 1) / total * 100 < 75:
                logger.info(f"Progress: 75% ({i}/{total})")

        logger.info(f"Progress: 100% ({total}/{total})")

        return results, failed_tickers, insufficient_data_tickers


def save_results_to_s3(results: Dict[str, Any], execution_date: str) -> str:
    """
    Save analysis results to S3.

    Args:
        results: Analysis results dictionary
        execution_date: Execution date in YYYY-MM-DD format

    Returns:
        str: S3 key where results were saved

    Raises:
        RuntimeError: If S3 upload fails
    """
    s3_key = f"{S3_PREFIX}{execution_date}/analysis_result.json"

    try:
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=s3_key,
            Body=json.dumps(results, indent=2, ensure_ascii=False),
            ContentType="application/json"
        )

        logger.info(f"Results saved to s3://{S3_BUCKET_NAME}/{s3_key}")
        return s3_key

    except ClientError as e:
        logger.error(f"Failed to save results to S3: {e}")
        raise RuntimeError(f"S3 upload failed: {e}")


def send_to_sqs(message: Dict[str, Any]) -> Optional[str]:
    """
    Send analysis result to SQS queue for report generation.

    Args:
        message: Message payload to send

    Returns:
        MessageId if successful, None if SQS_QUEUE_URL not configured

    Raises:
        RuntimeError: If SQS send fails
    """
    if not SQS_QUEUE_URL:
        logger.info("SQS_QUEUE_URL not configured, skipping SQS notification")
        return None

    try:
        response = sqs_client.send_message(
            QueueUrl=SQS_QUEUE_URL,
            MessageBody=json.dumps(message, ensure_ascii=False),
            MessageGroupId=f"stock-analysis-{message['execution_date']}",
            MessageDeduplicationId=str(uuid.uuid4())
        )
        message_id = response.get("MessageId")
        logger.info(f"Sent message to SQS: {message_id}")
        return message_id
    except ClientError as e:
        logger.error(f"Failed to send message to SQS: {e}")
        raise RuntimeError(f"SQS send failed: {e}")


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Lambda handler for stock moving average crossover analysis.

    Args:
        event: Lambda event object
        context: Lambda context object

    Returns:
        Dict containing execution summary
    """
    execution_date = datetime.now().strftime("%Y-%m-%d")
    logger.info(f"Starting analysis for {execution_date}")

    try:
        # Validate required environment variables
        if not S3_BUCKET_NAME:
            raise ValueError("S3_BUCKET_NAME environment variable is required")

        # Step 1: Get FMP API key
        logger.info("Retrieving FMP API key from Parameter Store")
        api_key = get_fmp_api_key()

        # Step 2: Retrieve ticker list from DynamoDB
        logger.info("Scanning DynamoDB for ticker list")
        tickers = scan_dynamodb_tickers()

        if not tickers:
            logger.warning("No tickers found in DynamoDB")
            return {
                "statusCode": 200,
                "body": json.dumps({
                    "message": "No tickers to analyze",
                    "execution_date": execution_date
                })
            }

        # Step 3: Fetch historical data and analyze
        logger.info(f"Starting API calls for {len(tickers)} tickers with concurrency limit {CONCURRENCY_LIMIT}")

        analysis_results, failed_tickers, insufficient_data_tickers = asyncio.run(
            fetch_all_historical_data(tickers, api_key)
        )

        # Check failure rate
        total_analyzed = len(analysis_results) + len(failed_tickers) + len(insufficient_data_tickers)
        failure_rate = len(failed_tickers) / total_analyzed if total_analyzed > 0 else 0

        if failure_rate > FAILURE_THRESHOLD:
            error_msg = f"Failure rate {failure_rate:.1%} exceeds threshold {FAILURE_THRESHOLD:.1%}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        # Step 4: Filter tickers that meet all conditions (golden cross)
        condition_met_tickers = [
            result for result in analysis_results
            if result.get("meets_all_conditions", False)
        ]

        # Step 4-1: Filter tickers with dead cross
        dead_cross_tickers = [
            result for result in analysis_results
            if result.get("dead_cross", False)
        ]

        # Step 4-2: Filter tickers with MACD golden cross
        macd_golden_cross_tickers = [
            result for result in analysis_results
            if result.get("macd_golden_cross", False)
        ]

        # Step 4-3: Filter tickers with MACD dead cross
        macd_dead_cross_tickers = [
            result for result in analysis_results
            if result.get("macd_dead_cross", False)
        ]

        # Step 5: Prepare results for S3
        results_data = {
            "execution_date": execution_date,
            "total_tickers": len(tickers),
            "analyzed_tickers": len(analysis_results),
            "failed_tickers": failed_tickers,
            "insufficient_data_tickers": insufficient_data_tickers,
            "condition_met_count": len(condition_met_tickers),
            "condition_met_tickers": [
                {
                    "ticker": r["ticker"],
                    "current_price": r["current_price"],
                    "sma_15": r["sma_15"],
                    "sma_50": r["sma_50"],
                    "sma_120": r["sma_120"],
                    "golden_cross": r["golden_cross"],
                    "above_sma_120": r["above_sma_120"]
                }
                for r in condition_met_tickers
            ],
            "dead_cross_count": len(dead_cross_tickers),
            "dead_cross_tickers": [
                {
                    "ticker": r["ticker"],
                    "current_price": r["current_price"],
                    "sma_15": r["sma_15"],
                    "sma_50": r["sma_50"],
                    "sma_120": r["sma_120"],
                    "dead_cross": r["dead_cross"],
                    "above_sma_120": r["above_sma_120"]
                }
                for r in dead_cross_tickers
            ],
            "macd_golden_cross_count": len(macd_golden_cross_tickers),
            "macd_golden_cross_tickers": [
                {
                    "ticker": r["ticker"],
                    "current_price": r["current_price"],
                    "macd": r["macd"],
                    "macd_signal": r["macd_signal"],
                    "macd_histogram": r["macd_histogram"],
                    "macd_golden_cross": r["macd_golden_cross"]
                }
                for r in macd_golden_cross_tickers
            ],
            "macd_dead_cross_count": len(macd_dead_cross_tickers),
            "macd_dead_cross_tickers": [
                {
                    "ticker": r["ticker"],
                    "current_price": r["current_price"],
                    "macd": r["macd"],
                    "macd_signal": r["macd_signal"],
                    "macd_histogram": r["macd_histogram"],
                    "macd_dead_cross": r["macd_dead_cross"]
                }
                for r in macd_dead_cross_tickers
            ],
            "all_results": analysis_results
        }

        # Step 6: Save to S3
        s3_key = save_results_to_s3(results_data, execution_date)

        # Log final summary
        logger.info(
            f"Analysis complete - "
            f"Total: {len(tickers)}, "
            f"Analyzed: {len(analysis_results)}, "
            f"Failed: {len(failed_tickers)}, "
            f"Insufficient data: {len(insufficient_data_tickers)}, "
            f"Golden cross: {len(condition_met_tickers)}, "
            f"Dead cross: {len(dead_cross_tickers)}, "
            f"MACD golden cross: {len(macd_golden_cross_tickers)}, "
            f"MACD dead cross: {len(macd_dead_cross_tickers)}"
        )

        # Check remaining time
        remaining_time_ms = context.get_remaining_time_in_millis()
        if remaining_time_ms < TIMEOUT_BUFFER_SECONDS * 1000:
            logger.warning(f"Low remaining time: {remaining_time_ms}ms")

        # Step 7: Send result to SQS for report generation
        result_message = {
            "message": "Analysis completed successfully",
            "execution_date": execution_date,
            "total_tickers": len(tickers),
            "analyzed_tickers": len(analysis_results),
            "failed_tickers_count": len(failed_tickers),
            "insufficient_data_count": len(insufficient_data_tickers),
            "condition_met_count": len(condition_met_tickers),
            "dead_cross_count": len(dead_cross_tickers),
            "macd_golden_cross_count": len(macd_golden_cross_tickers),
            "macd_dead_cross_count": len(macd_dead_cross_tickers),
            "s3_location": f"s3://{S3_BUCKET_NAME}/{s3_key}"
        }

        send_to_sqs(result_message)

        return {
            "statusCode": 200,
            "body": json.dumps(result_message)
        }

    except Exception as e:
        logger.error(f"Lambda execution failed: {e}", exc_info=True)
        return {
            "statusCode": 500,
            "body": json.dumps({
                "message": "Analysis failed",
                "error": str(e),
                "execution_date": execution_date
            })
        }
