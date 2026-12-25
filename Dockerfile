FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/worker

FROM alpine:3.22
# Render makes secret files readable for group 1000.
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 app && \
    addgroup -g 1000 secrets && addgroup app secrets
COPY --from=build /out/ /usr/local/bin/
COPY scripts/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
USER app
EXPOSE 8080
# PROCESS=api | worker | all
ENV PROCESS=api
ENTRYPOINT ["/entrypoint.sh"]
