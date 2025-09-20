FROM golang:1.21-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o server ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o client ./cmd/client

FROM alpine:latest

RUN apk --no-cache add ca-certificates
RUN mkdir -p /app/data

WORKDIR /app

COPY --from=builder /app/server .
COPY --from=builder /app/client .

RUN chmod +x server client

EXPOSE 8080

CMD ["./server"]