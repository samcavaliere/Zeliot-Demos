# Nothing is compiled or downloaded here: app-bin and debezium.tar.gz are made beforehand by build.sh.
FROM eclipse-temurin:21-jre-alpine
COPY app-bin /app
ADD debezium.tar.gz /
COPY application.properties /debezium/config/application.properties
USER 65534
EXPOSE 8080
ENTRYPOINT ["/app"]
