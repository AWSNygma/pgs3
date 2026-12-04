#!/bin/zsh
# Remove everything scripts/aws-up.sh created (ids from .local/aws-state.env).
# Deletes the test bucket and ALL its contents.
set -uo pipefail
cd "${0:A:h}/.."
export AWS_REGION=${AWS_REGION:-us-east-1} AWS_PAGER=""
source .local/aws-state.env
[[ -n "${INST_A:-}${INST_B:-}" ]] && aws ec2 terminate-instances --instance-ids ${INST_A:-} ${INST_B:-} >/dev/null \
  && aws ec2 wait instance-terminated --instance-ids ${INST_A:-} ${INST_B:-}
EPS=(${EP_S3:-} ${EP_SSM:-} ${EP_SSMMESSAGES:-} ${EP_EC2MESSAGES:-})
if (( ${#EPS} )); then
  aws ec2 delete-vpc-endpoints --vpc-endpoint-ids $EPS >/dev/null
  for i in $(seq 1 60); do
    n=$(aws ec2 describe-vpc-endpoints --filters Name=vpc-id,Values=${VPC:-none} --query 'length(VpcEndpoints[?State!=`deleted`])' --output text)
    [[ $n == 0 ]] && break; sleep 5
  done
fi
[[ -n "${SG_EP:-}" ]] && aws ec2 delete-security-group --group-id $SG_EP
[[ -n "${SG:-}" ]] && aws ec2 delete-security-group --group-id $SG
[[ -n "${SUBNET_A:-}" ]] && aws ec2 delete-subnet --subnet-id $SUBNET_A
[[ -n "${SUBNET_B:-}" ]] && aws ec2 delete-subnet --subnet-id $SUBNET_B
[[ -n "${VPC:-}" ]] && aws ec2 delete-vpc --vpc-id $VPC
if [[ -n "${ROLE:-}" ]]; then
  aws iam remove-role-from-instance-profile --instance-profile-name pgs3-proxy-profile --role-name pgs3-proxy-role
  aws iam delete-instance-profile --instance-profile-name pgs3-proxy-profile
  aws iam detach-role-policy --role-name pgs3-proxy-role --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
  aws iam delete-role-policy --role-name pgs3-proxy-role --policy-name pgs3-bucket
  aws iam delete-role --role-name pgs3-proxy-role
fi
[[ -n "${BUCKET:-}" ]] && aws s3 rb s3://$BUCKET --force >/dev/null
mv .local/aws-state.env .local/aws-state.removed.$(date +%s)
echo "removed"
