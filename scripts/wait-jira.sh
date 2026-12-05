#!/bin/zsh
# wait-jira.sh <container> : wait until Jira's plugin system has fully started
for i in $(seq 1 180); do
  docker logs $1 2>&1 | grep -q "Plugin System Started" && { echo "plugins started after $((i*5))s"; sleep 20; exit 0; }
  sleep 5
done
echo "timeout waiting for plugins"; exit 1
