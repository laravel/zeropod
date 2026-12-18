FROM golang:1.27

RUN apt-get update && \
    apt-get install -y --no-install-recommends clang llvm bpftool libbpf-dev && \
    rm -rf /var/lib/apt/lists/*
# clang does not search the multiarch include dir when targeting bpf
RUN ln -s /usr/include/$(gcc -print-multiarch)/asm /usr/include/asm

RUN mkdir /headers
RUN cp /usr/include/bpf/bpf_* /headers
COPY activator/vmlinux.h.gz /headers
RUN gunzip /headers/vmlinux.h.gz

WORKDIR /app
ADD go.* /app
RUN go mod download
ENV GOCACHE=/tmp/go-cache

ENTRYPOINT ["go", "generate", "./..."]
