FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY chord/ chord/
COPY kademlia/ kademlia/
COPY cmd/ cmd/
RUN CGO_ENABLED=0 go build -o /bin/node ./cmd/node

FROM alpine:3.22
COPY --from=build /bin/node /usr/local/bin/chord
USER 65534:65534
EXPOSE 4170
ENTRYPOINT ["chord"]
