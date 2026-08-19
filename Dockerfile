# syntax=docker/dockerfile:1

# Stage 1: build the Go binary. The React dashboard is already embedded in the
# binary via //go:embed internal/web/dist, so no Node toolchain is needed in
# the image build.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/jobs-async ./cmd/jobs-async

# Stage 2: minimal runtime. Redis and PostgreSQL connections are internal, so
# no CA bundle is required; scratch keeps the image small.
FROM scratch
COPY --from=build /out/jobs-async /jobs-async
EXPOSE 8080
ENTRYPOINT ["/jobs-async"]