# Upstream stopped publishing minio/minio images and archived the repo, so this
# image is built from the last tagged release. `mc` is built the same way.
FROM docker.io/library/golang:1.25-bookworm AS build
ARG MINIO_TAG=RELEASE.2025-10-15T17-29-55Z
ARG MC_TAG=RELEASE.2025-08-13T08-35-41Z
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
RUN git clone --depth 1 --branch ${MINIO_TAG} https://github.com/minio/minio /src/minio \
 && cd /src/minio && go build -ldflags "-s -w" -o /out/minio .
RUN git clone --depth 1 --branch ${MC_TAG} https://github.com/minio/mc /src/mc \
 && cd /src/mc && go build -ldflags "-s -w" -o /out/mc .

FROM docker.io/library/debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/minio /out/mc /usr/local/bin/
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
