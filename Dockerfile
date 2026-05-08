FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY Notification/go.mod Notification/go.sum ./Notification/
COPY orders-generated/ ./orders-generated/
COPY Notification/ ./Notification/
WORKDIR /app/Notification
RUN go mod edit -replace github.com/erooohaaa/orders-generated=/app/orders-generated && go mod tidy && go mod download
RUN go build -o /notification-service ./cmd/notification-service
FROM alpine:3.19
WORKDIR /app
COPY --from=builder /notification-service .
CMD ["./notification-service"]