#!/bin/zsh
# Launch the Jira test host inside the pgs3 VPC (AZ a): Docker, Jira pointed at proxy A,
# Playwright for UI automation. Everything is loaded from the bucket (no internet).
set -euo pipefail
cd "${0:A:h}/.."
export AWS_REGION=${AWS_REGION:-us-east-1} AWS_PAGER=""
STATE=.local/aws-state.env
source $STATE
save() { echo "$1=$2" >> $STATE; export $1=$2; }
TAGS="Key=Project,Value=pgs3-test"
TYPE=${JIRA_TYPE:-t4g.2xlarge}
DB_HOST=${DB_HOST:-$IPA}

AMI=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64 --query Parameter.Value --output text)
ud=$(mktemp)
cat > $ud <<EOF
#!/bin/bash
set -e
dnf install -y -q docker
systemctl enable --now docker
mkdir -p /opt/e2e /opt/images
cd /opt/images
for i in jira playwright postgres; do aws s3 cp s3://$BUCKET/artifacts/images/\$i.tar.gz . --region $AWS_REGION --only-show-errors && docker load -i \$i.tar.gz && rm \$i.tar.gz; done
aws s3 cp s3://$BUCKET/artifacts/e2e.tgz /opt/e2e/ --region $AWS_REGION --only-show-errors && tar xzf /opt/e2e/e2e.tgz -C /opt/e2e && mkdir -p /opt/e2e/out
docker run -d --name jira --restart unless-stopped -p 8080:8080 \
  -e ATL_JDBC_URL=jdbc:postgresql://$DB_HOST:5433/jira -e ATL_JDBC_USER=jira -e ATL_JDBC_PASSWORD=$PGS3_PASSWORD \
  -e ATL_DB_DRIVER=org.postgresql.Driver -e ATL_DB_TYPE=postgres72 -e JVM_MAXIMUM_MEMORY=4096m \
  atlassian/jira-software:latest
EOF
[[ -z "${INST_J:-}" ]] && save INST_J $(aws ec2 run-instances --image-id $AMI --instance-type $TYPE --subnet-id $SUBNET_A \
  --security-group-ids $SG --iam-instance-profile Name=pgs3-proxy-profile --user-data file://$ud \
  --no-associate-public-ip-address --metadata-options HttpTokens=required \
  --block-device-mappings 'DeviceName=/dev/xvda,Ebs={VolumeSize=40,VolumeType=gp3,DeleteOnTermination=true}' \
  --tag-specifications "ResourceType=instance,Tags=[{$TAGS},{Key=Name,Value=pgs3-jira}]" \
  --query 'Instances[0].InstanceId' --output text)
rm $ud
aws ec2 wait instance-running --instance-ids $INST_J
aws ec2 describe-instances --instance-ids $INST_J --query 'Reservations[0].Instances[0].[InstanceId,Placement.AvailabilityZone,PrivateIpAddress]' --output text
