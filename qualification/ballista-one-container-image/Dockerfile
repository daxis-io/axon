FROM golang:1.26.4-bookworm@sha256:5a94593d87a066df5abb02969be911524963f53908292aa5a1a6096fc019012a AS build
WORKDIR /src
ENV GOOS=linux GOARCH=amd64 GOAMD64=v1 CGO_ENABLED=0 GOTOOLCHAIN=local
COPY main.go main_test.go ca.pem bindings.json ./
RUN test -z "$(gofmt -l .)" && go vet main.go main_test.go && go test -v main.go main_test.go && \
    mkdir -p /overlay/bin && \
    go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -o /overlay/bin/supervisor main.go && \
    chmod 0555 /overlay/bin/supervisor && install -m 0444 ca.pem bindings.json /overlay/ && \
    touch -d @0 /overlay /overlay/bin /overlay/bin/supervisor /overlay/ca.pem /overlay/bindings.json

FROM ubuntu:noble@sha256:b7521181b30c566b297c6b60a0a59124213353c05552c67c76285ffef2866486 AS sealed
COPY --chmod=0555 axon-ballista-spike /opt/axon/bin/axon-ballista-spike

FROM sealed
COPY --from=build /overlay/ /opt/axon/
ENV SSL_CERT_FILE=/opt/axon/ca.pem
USER 65532:65532
EXPOSE 8080
STOPSIGNAL SIGTERM
ENTRYPOINT ["/opt/axon/bin/supervisor"]
