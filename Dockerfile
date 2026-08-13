# Pinned to the SDK band that global.json requires. The floating 10.0 tag moved to the 10.0.400
# band, and global.json pins 10.0.302 with rollForward: latestPatch, which only rolls within
# 10.0.3xx - so the floating tag stopped satisfying it and restore failed with exit 155.
# A benchmark artifact should be built by a known compiler anyway.
FROM mcr.microsoft.com/dotnet/sdk:10.0.302 AS build
WORKDIR /src
COPY global.json .
COPY Directory.Build.props .
COPY Directory.Build.targets .
COPY Mediator.slnx .
COPY src/Mediator.Api/Mediator.Api.csproj src/Mediator.Api/
COPY src/Mediator.Core/Mediator.Core.csproj src/Mediator.Core/
COPY src/Mediator.Infrastructure/Mediator.Infrastructure.csproj src/Mediator.Infrastructure/
RUN dotnet restore src/Mediator.Api/Mediator.Api.csproj
COPY src/ src/
RUN dotnet publish src/Mediator.Api/Mediator.Api.csproj \
    -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends wget && rm -rf /var/lib/apt/lists/*
ENV DOTNET_GCServer=1 \
    ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
COPY --from=build --chown=app:app /app/publish .
USER app
ENTRYPOINT ["dotnet", "Mediator.Api.dll"]
