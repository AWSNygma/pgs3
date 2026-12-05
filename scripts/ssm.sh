#!/bin/zsh
# usage: ssm.sh <instance-id> <command> [timeout]
CID=$(aws ssm send-command --instance-ids $1 --document-name AWS-RunShellScript --timeout-seconds ${3:-600} --parameters commands="[\"$(echo $2 | sed 's/\\/\\\\/g; s/"/\\"/g')\"]" --query Command.CommandId --output text)
aws ssm wait command-executed --command-id $CID --instance-id $1 2>/dev/null
for i in $(seq 1 $(( (${3:-600} + 30) / 5 ))); do S=$(aws ssm get-command-invocation --command-id $CID --instance-id $1 --query Status --output text); [[ $S == InProgress || $S == Pending || $S == Delayed ]] || break; sleep 5; done
aws ssm get-command-invocation --command-id $CID --instance-id $1 --query '[StandardOutputContent,StandardErrorContent]' --output text
