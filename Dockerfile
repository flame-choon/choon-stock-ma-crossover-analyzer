FROM public.ecr.aws/lambda/python:3.14-arm64

COPY requirements.txt ${LAMBDA_TASK_ROOT}/
RUN pip install --no-cache-dir -r ${LAMBDA_TASK_ROOT}/requirements.txt

COPY lambda_function.py ${LAMBDA_TASK_ROOT}/

ENV CONCURRENCY_LIMIT=40
ENV DYNAMODB_TABLE_NAME=choon-mega-cap-tickers
ENV S3_BUCKET_NAME=choon-ticker-analysis-results
ENV S3_PREFIX=stocks/
ENV SQS_QUEUE_URL=https://sqs.ap-northeast-2.amazonaws.com/879780444466/choon-stock-analysis-report-queue.fifo

CMD ["lambda_function.lambda_handler"]
