# Hotel Package Saga

Four Go 1.26.2 applications coordinate a flight, hotel, and car-rental package:

- `saga` exposes `POST /trips`, sends SQS commands, and performs compensating actions in reverse order when a reservation fails.
- `flight`, `hotel`, and `rent` consume their own command queue and persist reservations in the shared PostgreSQL database.
- MiniStack emulates Amazon SQS at `http://localhost:4566`.

## Business Flow

A customer buys one travel package: flight, hotel, and car rental. The saga reserves the flight first, then the hotel, then the car. Each service records its own reservation after receiving an SQS command. If every reservation succeeds, the package is completed. If any reservation fails, the saga cancels every reservation that already succeeded, in reverse order, so the customer is not left with a partial package.

## Run

```sh
docker compose up --build
```

If port `4001` is occupied, choose another host port with `SAGA_PORT=14001 docker compose up --build` and use that port in the requests below.

Create a complete package:

```sh
curl -i localhost:4001/trips \
  -H 'Content-Type: application/json' \
  -d '{"destination":"Lisbon","flightNumber":"TP101","hotelName":"Alfama Hotel","carType":"compact"}'
```

Test compensation by selecting a service with `failAt` (`flight`, `hotel`, or `rent`):

```sh
curl -i localhost:4001/trips \
  -H 'Content-Type: application/json' \
  -d '{"destination":"Lisbon","flightNumber":"TP101","hotelName":"Alfama Hotel","carType":"compact","failAt":"rent"}'
```

The failed request returns `422` with status `compensated`. Any previously completed reservations for that saga have `status = 'cancelled'` in `flights_reserve` and `hotels`.

## Tables

`hotels`, `flights_reserve`, and `rents` store the three reservation types. `saga_transactions` records the overall orchestration outcome.
