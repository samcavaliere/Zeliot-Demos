# app-bin is built in the Condense editor first; see README.md.
FROM alpine:3
COPY app-bin /app
USER 65534
EXPOSE 8080
ENTRYPOINT ["/app"]
