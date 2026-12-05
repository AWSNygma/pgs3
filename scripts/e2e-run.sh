#!/bin/zsh
# e2e-run.sh <script.mjs> [args...] : push e2e/ to the Jira host and run it there in Playwright.
cd "${0:A:h}/.."
source .local/aws-state.env; export AWS_REGION=us-east-1 AWS_PAGER=""
tar czf .local/images/e2e.tgz -C e2e --exclude out .
aws s3 cp .local/images/e2e.tgz s3://$BUCKET/artifacts/e2e.tgz --only-show-errors
scripts/ssm.sh $INST_J "mkdir -p /opt/e2e/out && cd /opt/e2e && aws s3 cp s3://$BUCKET/artifacts/e2e.tgz . --region us-east-1 --only-show-errors && tar xzf e2e.tgz && docker run --rm --network host -e START=$START -e JIRA=http://localhost:8080 -e ADMIN_PASS=\$(cat /opt/e2e/.adminpass 2>/dev/null || echo admin-pgs3-test) -v /opt/e2e:/e2e -w /e2e mcr.microsoft.com/playwright:v1.62.1-jammy node $* 2>&1 | tee /opt/e2e/out/run.log | tail -${TAIL:-60}; aws s3 cp /opt/e2e/out s3://$BUCKET/e2e-out/ --recursive --region us-east-1 --only-show-errors" ${TIMEOUT:-3000}
mkdir -p e2e/out-aws; aws s3 cp s3://$BUCKET/e2e-out/ e2e/out-aws/ --recursive --only-show-errors
