# syntax=docker/dockerfile:1.7
# Multi-stage production image for Crawler.Host and optional synthetic WorkloadServer (.NET 11.0 / Linux, non-root, explicit pinned tags)

FROM mcr.microsoft.com/dotnet/sdk:11.0.101 AS build
WORKDIR /src

# Copy build governance, code style, solution, and lockfiles first to maximize layer caching with --locked-mode.
COPY .editorconfig global.json Directory.Build.props Directory.Build.targets Directory.Packages.props NuGet.config Crawler.Framework.slnx ./
COPY src/Crawler.Abstractions/Crawler.Abstractions.csproj src/Crawler.Abstractions/packages.lock.json src/Crawler.Abstractions/
COPY src/Crawler.Sdk/Crawler.Sdk.csproj src/Crawler.Sdk/packages.lock.json src/Crawler.Sdk/
COPY src/Crawler.Runtime/Crawler.Runtime.csproj src/Crawler.Runtime/packages.lock.json src/Crawler.Runtime/
COPY src/Crawler.Frontier/Crawler.Frontier.csproj src/Crawler.Frontier/packages.lock.json src/Crawler.Frontier/
COPY src/Crawler.Scheduling/Crawler.Scheduling.csproj src/Crawler.Scheduling/packages.lock.json src/Crawler.Scheduling/
COPY src/Crawler.Cluster/Crawler.Cluster.csproj src/Crawler.Cluster/packages.lock.json src/Crawler.Cluster/
COPY src/Crawler.Transport.Http/Crawler.Transport.Http.csproj src/Crawler.Transport.Http/packages.lock.json src/Crawler.Transport.Http/
COPY src/Crawler.Assets/Crawler.Assets.csproj src/Crawler.Assets/packages.lock.json src/Crawler.Assets/
COPY src/Crawler.Parsing/Crawler.Parsing.csproj src/Crawler.Parsing/packages.lock.json src/Crawler.Parsing/
COPY src/Crawler.Delivery/Crawler.Delivery.csproj src/Crawler.Delivery/packages.lock.json src/Crawler.Delivery/
COPY src/Crawler.Hosting/Crawler.Hosting.csproj src/Crawler.Hosting/packages.lock.json src/Crawler.Hosting/
COPY src/Crawler.Generators/Crawler.Generators.csproj src/Crawler.Generators/packages.lock.json src/Crawler.Generators/
COPY adapters/Crawler.Persistence.PostgreSql/Crawler.Persistence.PostgreSql.csproj adapters/Crawler.Persistence.PostgreSql/packages.lock.json adapters/Crawler.Persistence.PostgreSql/
COPY adapters/Crawler.Persistence.Sqlite/Crawler.Persistence.Sqlite.csproj adapters/Crawler.Persistence.Sqlite/packages.lock.json adapters/Crawler.Persistence.Sqlite/
COPY adapters/Crawler.Storage.Local/Crawler.Storage.Local.csproj adapters/Crawler.Storage.Local/packages.lock.json adapters/Crawler.Storage.Local/
COPY adapters/Crawler.Storage.S3/Crawler.Storage.S3.csproj adapters/Crawler.Storage.S3/packages.lock.json adapters/Crawler.Storage.S3/
COPY adapters/Crawler.Coordination.Redis/Crawler.Coordination.Redis.csproj adapters/Crawler.Coordination.Redis/packages.lock.json adapters/Crawler.Coordination.Redis/
COPY adapters/Crawler.Messaging.RabbitMq/Crawler.Messaging.RabbitMq.csproj adapters/Crawler.Messaging.RabbitMq/packages.lock.json adapters/Crawler.Messaging.RabbitMq/
COPY adapters/Crawler.Messaging.Kafka/Crawler.Messaging.Kafka.csproj adapters/Crawler.Messaging.Kafka/packages.lock.json adapters/Crawler.Messaging.Kafka/
COPY adapters/Crawler.Transport.Downloader/Crawler.Transport.Downloader.csproj adapters/Crawler.Transport.Downloader/packages.lock.json adapters/Crawler.Transport.Downloader/
COPY adapters/Crawler.Transport.Playwright/Crawler.Transport.Playwright.csproj adapters/Crawler.Transport.Playwright/packages.lock.json adapters/Crawler.Transport.Playwright/
COPY host/Crawler.Host/Crawler.Host.csproj host/Crawler.Host/packages.lock.json host/Crawler.Host/
COPY benchmarks/Crawler.Benchmarks.WorkloadServer/Crawler.Benchmarks.WorkloadServer.csproj benchmarks/Crawler.Benchmarks.WorkloadServer/packages.lock.json benchmarks/Crawler.Benchmarks.WorkloadServer/

RUN dotnet restore host/Crawler.Host/Crawler.Host.csproj --locked-mode \
    && dotnet restore benchmarks/Crawler.Benchmarks.WorkloadServer/Crawler.Benchmarks.WorkloadServer.csproj --locked-mode

COPY src/ src/
COPY adapters/ adapters/
COPY host/ host/
COPY benchmarks/Crawler.Benchmarks.WorkloadServer/ benchmarks/Crawler.Benchmarks.WorkloadServer/

RUN dotnet publish host/Crawler.Host/Crawler.Host.csproj \
    -c Release \
    --no-restore \
    -o /app/publish-host \
    && dotnet publish benchmarks/Crawler.Benchmarks.WorkloadServer/Crawler.Benchmarks.WorkloadServer.csproj \
    -c Release \
    --no-restore \
    -o /app/publish-workload

# Optional target for local/CI synthetic workload testing (`docker build --target workload-server ...`).
FROM mcr.microsoft.com/dotnet/aspnet:11.0.1 AS workload-server
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build --chown=1654:1654 /app/publish-workload ./

ENV DOTNET_EnableDiagnostics=0 \
    ASPNETCORE_ENVIRONMENT=Production

EXPOSE 5090

USER 1654

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["curl", "-fsS", "http://127.0.0.1:5090/health"]

ENTRYPOINT ["dotnet", "/app/Crawler.Benchmarks.WorkloadServer.dll"]
CMD ["--urls", "http://0.0.0.0:5090"]

# Default production runtime stage for Crawler.Host.
FROM mcr.microsoft.com/dotnet/aspnet:11.0.1 AS runtime
WORKDIR /app

# Install curl for container HEALTHCHECK against /health/live and prepare non-root writable state directory.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/lib/crawler /var/lib/crawler/packages /var/log/crawler \
    && chown -R "${APP_UID:-1654}:${APP_UID:-1654}" /var/lib/crawler /var/log/crawler

COPY --from=build --chown=1654:1654 /app/publish-host ./

ENV DOTNET_EnableDiagnostics=0 \
    ASPNETCORE_ENVIRONMENT=Production \
    CRAWLER_STORE_PATH=/var/lib/crawler

EXPOSE 5080 5081

USER 1654

HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=3 \
    CMD ["curl", "-fsS", "http://127.0.0.1:5080/health/live"]

ENTRYPOINT ["dotnet", "/app/Crawler.Host.dll", "serve"]
CMD ["--role", "all", "--storage", "sqlite", "--urls", "http://0.0.0.0:5080", "--grpc-urls", "http://0.0.0.0:5081", "--store", "/var/lib/crawler"]
