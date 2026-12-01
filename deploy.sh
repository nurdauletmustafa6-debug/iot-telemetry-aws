#!/bin/bash
# Deploys the whole IoT telemetry system from scratch. Run it in AWS CloudShell:
#   ADMIN_PASSWORD='choose-a-password' EMAIL='you@example.com' bash scripts/deploy.sh
# EMAIL is optional: without it, alerts are published to SNS but not emailed.
# If your account cannot create IAM roles (for example, AWS Academy Learner Lab),
# also pass ROLE_ARN=arn:aws:iam::<account-id>:role/LabRole
set -e
cd "$(dirname "$0")/.."
: "${ADMIN_PASSWORD:?Set ADMIN_PASSWORD, for example ADMIN_PASSWORD='my-secret' bash scripts/deploy.sh}"
REGION=${AWS_REGION:-$(aws configure get region)}
ACC=$(aws sts get-caller-identity --query Account --output text)
TABLE=iot-telemetry-data; DEVICES=iot-devices; QUEUE=iot-telemetry; TOPIC_NAME=iot-alerts
BUCKET=iot-telemetry-archive-$ACC; RULE=iot-simulator-every-minute; RT=python3.12
BUILD=$(mktemp -d)

echo "1/8 IAM role"
if [ -z "$ROLE_ARN" ]; then
  aws iam create-role --role-name iot-demo-role --assume-role-policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null 2>&1 || true
  for P in service-role/AWSLambdaBasicExecutionRole service-role/AWSLambdaSQSQueueExecutionRole AmazonDynamoDBFullAccess AmazonSNSFullAccess; do
    aws iam attach-role-policy --role-name iot-demo-role --policy-arn arn:aws:iam::aws:policy/$P
  done
  aws iam put-role-policy --role-name iot-demo-role --policy-name iot-extra --policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:SendMessage","sqs:GetQueueUrl","sqs:GetQueueAttributes","s3:PutObject","events:DescribeRule","events:EnableRule","events:DisableRule","lambda:GetEventSourceMapping","lambda:UpdateEventSourceMapping"],"Resource":"*"}]}'
  ROLE_ARN=arn:aws:iam::$ACC:role/iot-demo-role
  echo "   waiting for the role to propagate"; sleep 15
fi

echo "2/8 SQS queue, SNS topic, S3 bucket"
QURL=$(aws sqs create-queue --queue-name $QUEUE --attributes VisibilityTimeout=60 --query QueueUrl --output text)
QARN=$(aws sqs get-queue-attributes --queue-url $QURL --attribute-names QueueArn --query Attributes.QueueArn --output text)
TOPIC=$(aws sns create-topic --name $TOPIC_NAME --query TopicArn --output text)
if [ -n "$EMAIL" ]; then
  aws sns subscribe --topic-arn $TOPIC --protocol email --notification-endpoint "$EMAIL" >/dev/null
  echo "   confirmation email sent to $EMAIL"
fi
if [ "$REGION" = "us-east-1" ]; then aws s3api create-bucket --bucket $BUCKET >/dev/null 2>&1 || true
else aws s3api create-bucket --bucket $BUCKET --create-bucket-configuration LocationConstraint=$REGION >/dev/null 2>&1 || true; fi

echo "3/8 DynamoDB tables"
aws dynamodb create-table --table-name $TABLE --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S AttributeName=device_id,AttributeType=S AttributeName=ts,AttributeType=N \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
  --global-secondary-indexes '[{"IndexName":"dev-ts","KeySchema":[{"AttributeName":"device_id","KeyType":"HASH"},{"AttributeName":"ts","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' >/dev/null
aws dynamodb create-table --table-name $DEVICES --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=device_id,AttributeType=S --key-schema AttributeName=device_id,KeyType=HASH >/dev/null
aws dynamodb wait table-exists --table-name $TABLE
aws dynamodb wait table-exists --table-name $DEVICES
aws dynamodb update-time-to-live --table-name $TABLE --time-to-live-specification Enabled=true,AttributeName=expires >/dev/null

echo "4/8 five demo sensors"
python3 - <<'PY'
import boto3, time
from decimal import Decimal
t = boto3.resource("dynamodb").Table("iot-devices")
seed = [("Pump P-1", "Workshop 1", 70), ("Compressor C-2", "Workshop 1", 75), ("Conveyor motor", "Workshop 2", 70),
        ("Generator G-1", "Power unit", 80), ("Server rack", "Server room", 65)]
for i, (name, loc, tmax) in enumerate(seed, 1):
    t.put_item(Item={"device_id": "sensor-%03d" % i, "name": name, "location": loc, "temp_max": Decimal(tmax),
                     "battery_min": Decimal(15), "active": True, "created": int(time.time() * 1000)})
PY

echo "5/8 web dashboard (iot-web)"
python3 - "$BUILD" <<'PY'
import sys, zipfile
d = sys.argv[1]
for name, files in {"web": ["lambda_web.py", "index.html"], "proc": ["lambda_processor.py"], "sim": ["lambda_sim.py"]}.items():
    with zipfile.ZipFile(f"{d}/{name}.zip", "w", zipfile.ZIP_DEFLATED) as z:
        for f in files:
            z.write(f"src/{f}", f)
PY
aws lambda create-function --function-name iot-web --runtime $RT --role $ROLE_ARN --handler lambda_web.handler \
  --zip-file fileb://$BUILD/web.zip --timeout 15 --memory-size 256 \
  --environment "Variables={TABLE=$TABLE,DEVICES=$DEVICES,ADMIN_PASSWORD=$ADMIN_PASSWORD,RULE=$RULE,MAPPING=pending,QUEUE_URL=$QURL}" >/dev/null
aws lambda wait function-active-v2 --function-name iot-web
URL=$(aws lambda create-function-url-config --function-name iot-web --auth-type NONE --query FunctionUrl --output text)
aws lambda add-permission --function-name iot-web --statement-id url-public --action lambda:InvokeFunctionUrl \
  --principal "*" --function-url-auth-type NONE >/dev/null
aws lambda add-permission --function-name iot-web --statement-id url-invoke --action lambda:InvokeFunction \
  --principal "*" --invoked-via-function-url >/dev/null

echo "6/8 processor (iot-processor) triggered by SQS"
aws lambda create-function --function-name iot-processor --runtime $RT --role $ROLE_ARN --handler lambda_processor.handler \
  --zip-file fileb://$BUILD/proc.zip --timeout 30 \
  --environment "Variables={TABLE=$TABLE,DEVICES=$DEVICES,TOPIC=$TOPIC,SITE_URL=$URL}" >/dev/null
aws lambda wait function-active-v2 --function-name iot-processor
UUID=$(aws lambda create-event-source-mapping --function-name iot-processor --event-source-arn $QARN \
  --batch-size 50 --maximum-batching-window-in-seconds 1 --query UUID --output text)
aws lambda update-function-configuration --function-name iot-web \
  --environment "Variables={TABLE=$TABLE,DEVICES=$DEVICES,ADMIN_PASSWORD=$ADMIN_PASSWORD,RULE=$RULE,MAPPING=$UUID,QUEUE_URL=$QURL}" >/dev/null

echo "7/8 simulator (iot-simulator)"
aws lambda create-function --function-name iot-simulator --runtime $RT --role $ROLE_ARN --handler lambda_sim.handler \
  --zip-file fileb://$BUILD/sim.zip --timeout 64 \
  --environment "Variables={QUEUE_URL=$QURL,BUCKET=$BUCKET}" >/dev/null
aws lambda wait function-active-v2 --function-name iot-simulator

echo "8/8 EventBridge schedule, every minute"
RARN=$(aws events put-rule --name $RULE --schedule-expression "rate(1 minute)" --state ENABLED --query RuleArn --output text)
aws lambda add-permission --function-name iot-simulator --statement-id events-invoke --action lambda:InvokeFunction \
  --principal events.amazonaws.com --source-arn $RARN >/dev/null
SARN=$(aws lambda get-function --function-name iot-simulator --query Configuration.FunctionArn --output text)
aws events put-targets --rule $RULE --targets "Id=sim,Arn=$SARN" >/dev/null
aws lambda invoke --function-name iot-simulator --invocation-type Event /dev/null >/dev/null
rm -rf "$BUILD"

echo
echo "Done. Dashboard: $URL"
echo "Data appears within a minute. Log in on the dashboard with the ADMIN_PASSWORD you chose."
