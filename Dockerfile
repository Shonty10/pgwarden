FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /pgwarden ./cmd/pgwarden

FROM gcr.io/distroless/static-debian12
COPY --from=build /pgwarden /pgwarden
EXPOSE 6432 9090
ENTRYPOINT ["/pgwarden"]
