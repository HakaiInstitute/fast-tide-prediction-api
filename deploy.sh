#!/bin/bash
set -euo pipefail

# Configuration
APP_NAME="fast-tide-prediction-api"
AWS_REGION="${AWS_REGION:-us-east-1}"
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
ECR_REPO="${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/${APP_NAME}"
# Use git commit hash + timestamp for unique tags to force redeployment
GIT_COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo "unknown")
TIMESTAMP=$(date +%s)
IMAGE_TAG="${IMAGE_TAG:-${GIT_COMMIT}-${TIMESTAMP}}"
PROJECT_TAG="fast-tide-prediction"

echo "=== Deploying ${APP_NAME} to AWS App Runner ==="
echo "Region: ${AWS_REGION}"
echo "Account: ${AWS_ACCOUNT_ID}"
echo "ECR Repo: ${ECR_REPO}"
echo "Image Tag: ${IMAGE_TAG}"

# 1. Create ECR repository if it doesn't exist
echo ""
echo "=== Creating ECR repository (if needed) ==="
if ! aws ecr describe-repositories --repository-names "${APP_NAME}" --region "${AWS_REGION}" 2>/dev/null; then
    aws ecr create-repository \
        --repository-name "${APP_NAME}" \
        --region "${AWS_REGION}" \
        --tags "Key=Project,Value=${PROJECT_TAG}"
fi

# 2. Login to ECR
echo ""
echo "=== Logging into ECR ==="
aws ecr get-login-password --region "${AWS_REGION}" | \
    docker login --username AWS --password-stdin "${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"

# 3. Build Docker image with explicit platform
echo ""
echo "=== Building Docker image (platform: linux/amd64) ==="
docker build --platform linux/amd64 -t "${APP_NAME}:${IMAGE_TAG}" .

# 4. Tag and push to ECR
echo ""
echo "=== Pushing to ECR ==="
docker tag "${APP_NAME}:${IMAGE_TAG}" "${ECR_REPO}:${IMAGE_TAG}"
docker push "${ECR_REPO}:${IMAGE_TAG}"

# 5. Create App Runner Access Role if it doesn't exist
echo ""
echo "=== Setting up IAM roles ==="
APPRUNNER_ECR_ROLE_NAME="AppRunnerECRAccessRole"
APPRUNNER_INSTANCE_ROLE_NAME="AppRunnerInstanceRole-${APP_NAME}"

# Create ECR access role for App Runner
if ! aws iam get-role --role-name "${APPRUNNER_ECR_ROLE_NAME}" 2>/dev/null; then
    echo "Creating ECR access role..."
    aws iam create-role \
        --role-name "${APPRUNNER_ECR_ROLE_NAME}" \
        --assume-role-policy-document '{
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"Service": "build.apprunner.amazonaws.com"},
                "Action": "sts:AssumeRole"
            }]
        }' \
        --tags "Key=Project,Value=${PROJECT_TAG}"
    aws iam attach-role-policy \
        --role-name "${APPRUNNER_ECR_ROLE_NAME}" \
        --policy-arn "arn:aws:iam::aws:policy/service-role/AWSAppRunnerServicePolicyForECRAccess"
    echo "Waiting for role to propagate..."
    sleep 10
fi
APPRUNNER_ECR_ROLE_ARN=$(aws iam get-role --role-name "${APPRUNNER_ECR_ROLE_NAME}" --query 'Role.Arn' --output text)

# Create instance role for S3 access
if ! aws iam get-role --role-name "${APPRUNNER_INSTANCE_ROLE_NAME}" 2>/dev/null; then
    echo "Creating instance role for S3 access..."
    aws iam create-role \
        --role-name "${APPRUNNER_INSTANCE_ROLE_NAME}" \
        --assume-role-policy-document '{
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"Service": "tasks.apprunner.amazonaws.com"},
                "Action": "sts:AssumeRole"
            }]
        }' \
        --tags "Key=Project,Value=${PROJECT_TAG}"
    # Attach S3 read-only policy for accessing tide data
    aws iam attach-role-policy \
        --role-name "${APPRUNNER_INSTANCE_ROLE_NAME}" \
        --policy-arn "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"
    echo "Waiting for role to propagate..."
    sleep 10
fi
APPRUNNER_INSTANCE_ROLE_ARN=$(aws iam get-role --role-name "${APPRUNNER_INSTANCE_ROLE_NAME}" --query 'Role.Arn' --output text)

# 6. Create or update App Runner service
echo ""
echo "=== Deploying to App Runner ==="
SERVICE_ARN=$(aws apprunner list-services --region "${AWS_REGION}" \
    --query "ServiceSummaryList[?ServiceName=='${APP_NAME}'].ServiceArn | [0]" --output text)

# Build source configuration JSON
SOURCE_CONFIG=$(cat <<EOF
{
    "AuthenticationConfiguration": {
        "AccessRoleArn": "${APPRUNNER_ECR_ROLE_ARN}"
    },
    "ImageRepository": {
        "ImageIdentifier": "${ECR_REPO}:${IMAGE_TAG}",
        "ImageRepositoryType": "ECR",
        "ImageConfiguration": {
            "Port": "8000",
            "RuntimeEnvironmentVariables": {
                "FAST_TIDE_PREDICTION_AUTH_USERNAME": "admin",
                "FAST_TIDE_PREDICTION_AUTH_PASSWORD": "admin",
                "FAST_TIDE_PREDICTION_STATION_DATA_PATH": "s3://fast-tide-prediction-data-aa21bk/station_data.parquet",
                "FAST_TIDE_PREDICTION_STATION_CONSTITUENTS_DIR": "s3://fast-tide-prediction-data-aa21bk/station_constituents/"
            }
        }
    }
}
EOF
)

# Build instance configuration JSON
INSTANCE_CONFIG=$(cat <<EOF
{
    "Cpu": "1024",
    "Memory": "2048",
    "InstanceRoleArn": "${APPRUNNER_INSTANCE_ROLE_ARN}"
}
EOF
)

if [ "${SERVICE_ARN}" = "None" ] || [ -z "${SERVICE_ARN}" ]; then
    echo "Creating new App Runner service..."
    aws apprunner create-service \
        --service-name "${APP_NAME}" \
        --source-configuration "${SOURCE_CONFIG}" \
        --instance-configuration "${INSTANCE_CONFIG}" \
        --tags "Key=Project,Value=${PROJECT_TAG}" \
        --region "${AWS_REGION}"
else
    echo "Updating existing App Runner service..."
    aws apprunner update-service \
        --service-arn "${SERVICE_ARN}" \
        --source-configuration "${SOURCE_CONFIG}" \
        --instance-configuration "${INSTANCE_CONFIG}" \
        --region "${AWS_REGION}"
fi

# 7. Wait for service to be running and get URL
echo ""
echo "=== Waiting for service to be ready ==="
SERVICE_ARN=$(aws apprunner list-services --region "${AWS_REGION}" \
    --query "ServiceSummaryList[?ServiceName=='${APP_NAME}'].ServiceArn | [0]" --output text)

aws apprunner wait service-running --service-arn "${SERVICE_ARN}" --region "${AWS_REGION}" 2>/dev/null || true

SERVICE_URL=$(aws apprunner describe-service --service-arn "${SERVICE_ARN}" --region "${AWS_REGION}" \
    --query 'Service.ServiceUrl' --output text)

echo ""
echo "=== Deployment complete! ==="
echo "Service URL: https://${SERVICE_URL}"
echo ""
echo "Test with: curl https://${SERVICE_URL}/health"
