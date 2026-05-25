FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git
WORKDIR /app
COPY . .
RUN go mod tidy && go build -o stream-tester .

FROM alpine:3.19
WORKDIR /app
COPY --from=builder /app/stream-tester .
EXPOSE 8083
CMD ["./stream-tester"]
