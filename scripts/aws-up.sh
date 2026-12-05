#!/bin/zsh
# Deploy two pgs3 proxies in two AZs sharing one S3 bucket. Records resource ids in
# .local/aws-state.env so scripts/aws-down.sh can remove exactly what was created.
# No internet path at all: proxies accept 5433 only from the same security group, reach S3
# through a gateway endpoint, and are administered through SSM Run Command (no SSH).
set -euo pipefail
cd "${0:A:h}/.."
export AWS_REGION=${AWS_REGION:-us-east-1} AWS_PAGER=""
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
STATE=.local/aws-state.env
touch $STATE; source $STATE
save() { echo "$1=$2" >> $STATE; export $1=$2; }
TAGS="Key=Project,Value=pgs3-test"

BUCKET=${BUCKET:-pgs3-test-$ACCOUNT-use1}
AZ_A=${AZ_A:-us-east-1a}; AZ_B=${AZ_B:-us-east-1b}
TYPE=${TYPE:-t4g.medium}

# --- bucket (private, SSE-S3 by default)
if ! aws s3api head-bucket --bucket $BUCKET 2>/dev/null; then
  aws s3api create-bucket --bucket $BUCKET >/dev/null
  aws s3api put-public-access-block --bucket $BUCKET --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
  aws s3api put-bucket-tagging --bucket $BUCKET --tagging "TagSet=[{$TAGS}]"
  save BUCKET $BUCKET
fi

# --- IAM role: this bucket only, plus SSM agent
if [[ -z "${ROLE:-}" ]]; then
  aws iam create-role --role-name pgs3-proxy-role --tags $TAGS --assume-role-policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
  aws iam put-role-policy --role-name pgs3-proxy-role --policy-name pgs3-bucket --policy-document "{
    \"Version\":\"2012-10-17\",\"Statement\":[
     {\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\",\"s3:DeleteObject\"],\"Resource\":\"arn:aws:s3:::$BUCKET/*\"},
     {\"Effect\":\"Allow\",\"Action\":\"s3:ListBucket\",\"Resource\":\"arn:aws:s3:::$BUCKET\"}]}"
  aws iam attach-role-policy --role-name pgs3-proxy-role --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
  aws iam create-instance-profile --instance-profile-name pgs3-proxy-profile --tags $TAGS >/dev/null
  aws iam add-role-to-instance-profile --instance-profile-name pgs3-proxy-profile --role-name pgs3-proxy-role
  save ROLE pgs3-proxy-role
  sleep 10 # instance profile propagation
fi

# --- private VPC: two subnets in two AZs, no internet gateway. This account blocks
# inbound internet traffic (VPC Block Public Access = block-ingress), which also breaks
# return traffic through an IGW, so AWS services are reached via VPC endpoints.
if [[ -z "${VPC:-}" ]]; then
  save VPC $(aws ec2 create-vpc --cidr-block 10.42.0.0/16 --tag-specifications "ResourceType=vpc,Tags=[{$TAGS},{Key=Name,Value=pgs3-test}]" --query Vpc.VpcId --output text)
  aws ec2 modify-vpc-attribute --vpc-id $VPC --enable-dns-support
  aws ec2 modify-vpc-attribute --vpc-id $VPC --enable-dns-hostnames
fi
[[ -z "${SUBNET_A:-}" ]] && save SUBNET_A $(aws ec2 create-subnet --vpc-id $VPC --cidr-block 10.42.1.0/24 --availability-zone $AZ_A --tag-specifications "ResourceType=subnet,Tags=[{$TAGS}]" --query Subnet.SubnetId --output text)
[[ -z "${SUBNET_B:-}" ]] && save SUBNET_B $(aws ec2 create-subnet --vpc-id $VPC --cidr-block 10.42.2.0/24 --availability-zone $AZ_B --tag-specifications "ResourceType=subnet,Tags=[{$TAGS}]" --query Subnet.SubnetId --output text)
RTB=$(aws ec2 describe-route-tables --filters Name=vpc-id,Values=$VPC Name=association.main,Values=true --query 'RouteTables[0].RouteTableId' --output text)
if [[ -z "${SG:-}" ]]; then
  save SG $(aws ec2 create-security-group --group-name pgs3-proxy-sg --description "pgs3 proxies: 5433 intra-group only" \
    --vpc-id $VPC --tag-specifications "ResourceType=security-group,Tags=[{$TAGS}]" --query GroupId --output text)
  aws ec2 authorize-security-group-ingress --group-id $SG --protocol tcp --port 5433 --source-group $SG >/dev/null
fi
if [[ -z "${SG_EP:-}" ]]; then
  save SG_EP $(aws ec2 create-security-group --group-name pgs3-endpoint-sg --description "pgs3: HTTPS to VPC endpoints" \
    --vpc-id $VPC --tag-specifications "ResourceType=security-group,Tags=[{$TAGS}]" --query GroupId --output text)
  aws ec2 authorize-security-group-ingress --group-id $SG_EP --protocol tcp --port 443 --source-group $SG >/dev/null
fi
[[ -z "${EP_S3:-}" ]] && save EP_S3 $(aws ec2 create-vpc-endpoint --vpc-id $VPC --vpc-endpoint-type Gateway \
  --service-name com.amazonaws.$AWS_REGION.s3 --route-table-ids $RTB --tag-specifications "ResourceType=vpc-endpoint,Tags=[{$TAGS}]" --query VpcEndpoint.VpcEndpointId --output text)
for svc in ssm ssmmessages ec2messages; do
  var=EP_${svc:u}
  if [[ -z "${(P)var:-}" ]]; then
    save $var $(aws ec2 create-vpc-endpoint --vpc-id $VPC --vpc-endpoint-type Interface --service-name com.amazonaws.$AWS_REGION.$svc \
      --subnet-ids $SUBNET_A $SUBNET_B --security-group-ids $SG_EP --private-dns-enabled \
      --tag-specifications "ResourceType=vpc-endpoint,Tags=[{$TAGS}]" --query VpcEndpoint.VpcEndpointId --output text)
  fi
done

# --- artifacts: proxy binary (linux arm64), workload harness, Jira's pgjdbc driver
aws s3 cp .local/linux-target/release/pgs3 s3://$BUCKET/artifacts/pgs3 --only-show-errors
aws s3 cp .local/artifacts/ s3://$BUCKET/artifacts/ --recursive --only-show-errors

if [[ -z "${PGS3_PASSWORD:-}" ]]; then
  save PGS3_PASSWORD $(openssl rand -hex 16)
fi

AMI=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64 --query Parameter.Value --output text)
launch() { # name subnet
  local subnet=$2
  local ud=$(mktemp)
  cat > $ud <<EOF
#!/bin/bash
set -e
mkdir -p /opt/pgs3
aws s3 cp s3://$BUCKET/artifacts/ /opt/pgs3/ --recursive --region $AWS_REGION
chmod +x /opt/pgs3/pgs3
AZID=\$(TOKEN=\$(curl -s -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60'); curl -s -H "X-aws-ec2-metadata-token: \$TOKEN" http://169.254.169.254/latest/meta-data/placement/availability-zone-id)
cat > /etc/pgs3.env <<ENV
PGS3_BUCKET=$BUCKET
PGS3_PREFIX=db/run1
PGS3_LISTEN=0.0.0.0:5433
PGS3_PROXY_ID=$1-\$AZID
PGS3_PASSWORD=$PGS3_PASSWORD
AWS_REGION=$AWS_REGION
RUST_LOG=info
ENV
chmod 600 /etc/pgs3.env
cat > /etc/systemd/system/pgs3.service <<UNIT
[Unit]
After=network-online.target
[Service]
EnvironmentFile=/etc/pgs3.env
ExecStart=/opt/pgs3/pgs3
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now pgs3
dnf install -y -q java-21-amazon-corretto-headless
EOF
  aws ec2 run-instances --image-id $AMI --instance-type $TYPE --subnet-id $subnet --security-group-ids $SG \
    --no-associate-public-ip-address \
    --iam-instance-profile Name=pgs3-proxy-profile --user-data file://$ud \
    --metadata-options HttpTokens=required \
    --tag-specifications "ResourceType=instance,Tags=[{$TAGS},{Key=Name,Value=pgs3-$1}]" \
    --query 'Instances[0].InstanceId' --output text
  rm $ud
}
[[ -z "${INST_A:-}" ]] && save INST_A $(launch proxy-a $SUBNET_A)
[[ -z "${INST_B:-}" ]] && save INST_B $(launch proxy-b $SUBNET_B)
aws ec2 wait instance-running --instance-ids $INST_A $INST_B
aws ec2 describe-instances --instance-ids $INST_A $INST_B \
  --query 'Reservations[].Instances[].[Tags[?Key==`Name`]|[0].Value,InstanceId,Placement.AvailabilityZone,PrivateIpAddress]' --output text
