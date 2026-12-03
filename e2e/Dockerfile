FROM golang:1.27

RUN apt-get update && \
    apt-get install -y --no-install-recommends docker-cli docker-buildx iptables && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /app
ADD go.* /app
RUN go mod download
