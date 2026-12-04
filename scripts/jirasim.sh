#!/bin/zsh
# Run the Jira-like JDBC workload in the Jira image (JDK 21 + Jira's bundled pgjdbc 42.7.3).
cd "${0:A:h}/.."
docker run --rm -v "$PWD/harness:/h:ro" --entrypoint java \
  -e URLS="${URLS:-jdbc:postgresql://host.docker.internal:5433/jira,jdbc:postgresql://host.docker.internal:5434/jira}" \
  -e DB_USER=jira -e DB_PASS="${PGS3_PASSWORD:-devpass}" -e THREADS="${THREADS:-4}" -e SECONDS="${SECONDS_RUN:-30}" \
  -e PROJECTS="${PROJECTS:-5}" -e SETUP="${SETUP:-1}" \
  atlassian/jira-software:latest -cp /opt/atlassian/jira/lib/postgresql-42.7.3.jar /h/JiraSim.java
