#!/bin/zsh
# Fresh local proxies + fresh Jira container + automated setup wizard.
#   scripts/jira-local.sh <prefix>
cd "${0:A:h}/.."
PREFIX=${1:?prefix}
docker rm -f pgs3-jira >/dev/null 2>&1
RUST_LOG=${RUST_LOG:-info} scripts/dev.sh start $PREFIX >/dev/null
docker run -d --name pgs3-jira -p 18081:8080 \
  -e ATL_JDBC_URL=jdbc:postgresql://host.docker.internal:5433/jira -e ATL_JDBC_USER=jira \
  -e ATL_JDBC_PASSWORD=${PGS3_PASSWORD:-devpass} -e ATL_DB_DRIVER=org.postgresql.Driver -e ATL_DB_TYPE=postgres72 \
  -e JVM_MAXIMUM_MEMORY=2048m atlassian/jira-software:latest >/dev/null
for i in $(seq 1 120); do
  c=$(curl -s -o /dev/null -w "%{http_code}" 'http://localhost:18081/secure/SetupApplicationProperties!default.jspa')
  [[ $c == 200 ]] && break; sleep 5
done
echo "jira boot: $((i*5))s"
rm -f e2e/out/setup-*
docker run --rm -v "$PWD/e2e":/e2e -w /e2e mcr.microsoft.com/playwright:v1.62.1-jammy node setup.mjs 2>&1 | grep -E "^\[|Error:" | head -20
echo "--- proxy warnings"
sed 's/\x1b\[[0-9;]*m//g' .local/proxy-a.log | grep WARN | grep -v "slow S3" | sed -E 's/^.*WARN //' | cut -c1-260 | sort | uniq -c | sort -rn | head -15
echo "--- jira SQL errors"
docker exec pgs3-jira sh -c 'grep -hE "PSQLException|not found in this ResultSet" /var/atlassian/application-data/jira/log/atlassian-jira.log' | sed -E 's/^.*(PSQLException|ERROR)/\1/' | cut -c1-200 | sort | uniq -c | sort -rn | head -10
