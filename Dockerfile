# 阶段一：准备依赖和源码、最大化缓存

# 选择Go 1.26做构建环境
FROM golang:1.26-bookworm AS source  

ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=$GOPROXY

# 指定容器内的工作目录
WORKDIR /src    

# 将本地项目根目录下的 go.mod 和 go.sum 复制到镜像构建阶段的 /src 目录
COPY go.mod go.sum ./

# 拆开两步的原因是为了复用缓存
RUN go mod download

# 将根目录下的Go源码拷进工作目录
COPY *.go ./

# 阶段二：静态编译出Linux二进制。继承第一阶段的环境，编译Go程序
FROM source AS builder

RUN CGO_ENABLED=0 GOOS=linux go build \
    -mod=readonly \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/k8s-diag-agent \
    .

# 构建最后运行镜像，scratch表示从一个空的文件系统开始构建镜像
FROM scratch

COPY --from=builder /out/k8s-diag-agent /k8s-diag-agent

COPY --from=builder \
    /etc/ssl/certs/ca-certificates.crt \
    /etc/ssl/certs/ca-certificates.crt

USER 65532:65532

ENTRYPOINT ["/k8s-diag-agent"]