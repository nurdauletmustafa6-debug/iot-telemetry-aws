#!/bin/bash
# Deletes every resource created by deploy.sh.
ACC=$(aws sts get-caller-identity --query Account --output text)
aws events remove-targets --rule iot-simulator-every-minute --ids sim >/dev/null
aws events delete-rule --name iot-simulator-every-minute
for U in $(aws lambda list-event-source-mappings --function-name iot-processor --query 'EventSourceMappings[].UUID' --output text); do
  aws lambda delete-event-source-mapping --uuid $U >/dev/null
done
for F in iot-simulator iot-processor iot-web; do aws lambda delete-function --function-name $F; done
aws sqs delete-queue --queue-url $(aws sqs get-queue-url --queue-name iot-telemetry --query QueueUrl --output text)
aws dynamodb delete-table --table-name iot-telemetry-data >/dev/null
aws dynamodb delete-table --table-name iot-devices >/dev/null
aws sns delete-topic --topic-arn $(aws sns list-topics --query "Topics[?ends_with(TopicArn,':iot-alerts')].TopicArn" --output text)
aws s3 rb s3://iot-telemetry-archive-$ACC --force
for P in service-role/AWSLambdaBasicExecutionRole service-role/AWSLambdaSQSQueueExecutionRole AmazonDynamoDBFullAccess AmazonSNSFullAccess; do
  aws iam detach-role-policy --role-name iot-demo-role --policy-arn arn:aws:iam::aws:policy/$P 2>/dev/null
done
aws iam delete-role-policy --role-name iot-demo-role --policy-name iot-extra 2>/dev/null
aws iam delete-role --role-name iot-demo-role 2>/dev/null
echo "All project resources deleted."
