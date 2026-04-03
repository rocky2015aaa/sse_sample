# Use the official Go image as the base image
FROM golang:1.22-alpine AS builder

# Set the working directory
WORKDIR /app

# Copy go.mod and go.sum files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy the source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/server ./cmd/server

# Use a minimal alpine image for the final image
FROM alpine:latest

# Install tini
RUN apk add --no-cache tini

# Set the working directory
WORKDIR /app

# Copy the binary from the builder stage
COPY --from=builder /app/server /app/server

# Copy the static files
COPY static /app/static

# Copy the config file
COPY config/config.yaml /app/config/config.yaml

# Expose the port
EXPOSE 8915

# Use tini as the init process
ENTRYPOINT ["/sbin/tini", "--"]

# Run the server
CMD ["/app/server"] 