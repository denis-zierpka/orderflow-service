FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/order-api ./cmd/order-api \
 && CGO_ENABLED=0 go build -o /out/payment-worker ./cmd/payment-worker \
 && CGO_ENABLED=0 go build -o /out/notification-worker ./cmd/notification-worker \
 && CGO_ENABLED=0 go build -o /out/payment-gateway-mock ./cmd/payment-gateway-mock

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/ /bin/
