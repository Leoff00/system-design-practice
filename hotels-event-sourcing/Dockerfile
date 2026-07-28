FROM golang:1.26.2-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG APP
RUN CGO_ENABLED=0 go build -o /app ./cmd/${APP}

FROM alpine:3.22
COPY --from=build /app /app
ENTRYPOINT ["/app"]
