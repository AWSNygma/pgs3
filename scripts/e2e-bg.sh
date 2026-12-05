#!/bin/zsh
# e2e-bg.sh <script.mjs> [ENV=val ...]: run an e2e script on the Jira host in the background,
# wait for it, print PASS/FAIL lines, and copy artifacts to e2e/out-aws/.
cd "${0:A:h}/.."
source .local/aws-state.env; export AWS_REGION=us-east-1 AWS_PAGER=""
SCRIPT=$1; shift; ENVS=""; for kv in "$@"; do ENVS="$ENVS -e $kv"; done
tar czf .local/images/e2e.tgz -C e2e --exclude out --exclude out-aws . && aws s3 cp .local/images/e2e.tgz s3://$BUCKET/artifacts/e2e.tgz --only-show-errors
CID=$(aws ssm send-command --instance-ids $INST_J --document-name AWS-RunShellScript --timeout-seconds 7200 --parameters "commands=[\"mkdir -p /opt/e2e/out && cd /opt/e2e && aws s3 cp s3://$BUCKET/artifacts/e2e.tgz . --region us-east-1 --only-show-errors && tar xzf e2e.tgz 2>/dev/null; docker run --rm --network host -e JIRA=http://localhost:8080 $ENVS -v /opt/e2e:/e2e -w /e2e mcr.microsoft.com/playwright:v1.62.1-jammy node $SCRIPT > /opt/e2e/out/run-$SCRIPT.log 2>&1; echo exit=\$? >> /opt/e2e/out/run-$SCRIPT.log; aws s3 cp /opt/e2e/out s3://$BUCKET/e2e-out/ --recursive --region us-east-1 --only-show-errors\"]" --query Command.CommandId --output text)
for i in $(seq 1 110); do S=$(aws ssm get-command-invocation --command-id $CID --instance-id $INST_J --query Status --output text 2>/dev/null); [[ $S == InProgress || $S == Pending || -z $S ]] || break; sleep 15; done
mkdir -p e2e/out-aws; aws s3 cp s3://$BUCKET/e2e-out/ e2e/out-aws/ --recursive --only-show-errors
grep -E '^(PASS|FAIL|SUMMARY|exit)' e2e/out-aws/run-$SCRIPT.log | cut -c1-300
