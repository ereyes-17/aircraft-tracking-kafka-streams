FROM docker.elastic.co/logstash/logstash:8.17.0

# Community plugin — syncs MongoDB collections into Logstash
RUN logstash-plugin install logstash-input-mongodb

# PostgreSQL JDBC driver — required by logstash-input-jdbc
RUN mkdir -p /usr/share/logstash/drivers && \
    curl -fL https://jdbc.postgresql.org/download/postgresql-42.7.3.jar \
         -o /usr/share/logstash/drivers/postgresql.jar
