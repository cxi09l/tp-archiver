FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/tp-archiver ./cmd/tp-archiver
# The dependencies' licenses require their notices to ship with the binary.
# go-licenses cannot classify one of Thrift's notices, so copy those directly.
RUN go run github.com/google/go-licenses/v2@v2.0.1 save ./cmd/tp-archiver \
      --ignore github.com/tupora/tp-archiver --ignore github.com/apache/thrift \
      --save_path /out/licenses \
    && mkdir -p /out/licenses/github.com/apache/thrift \
    && cd "$(go list -m -f '{{.Dir}}' github.com/apache/thrift)" \
    && cp LICENSE NOTICE /out/licenses/github.com/apache/thrift/

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/tp-archiver /usr/local/bin/tp-archiver
COPY --from=build /out/licenses /licenses
COPY LICENSE.md /licenses/tp-archiver/LICENSE.md
ENTRYPOINT ["tp-archiver"]
