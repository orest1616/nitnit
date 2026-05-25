FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git
WORKDIR /app
COPY . .
RUN go mod tidy && go build -o camera-simulator .

FROM alpine:3.19
# ffmpeg for stream generation, ttf-freefont + fontconfig for drawtext overlays
RUN apk add --no-cache ffmpeg ttf-freefont fontconfig \
    && fc-cache -f
WORKDIR /app
COPY --from=builder /app/camera-simulator .
EXPOSE 8081
CMD ["./camera-simulator"]
