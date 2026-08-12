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
# The base image is Ubuntu 24.04 and ships groupadd/useradd, not the busybox-style
# addgroup/adduser this stage used to call - so the build failed with exit 127.
# It also already provides a non-root user for exactly this purpose:
#   app:x:1654:1654::/home/app:/bin/sh   with   ENV APP_UID=1654
# so creating our own is redundant as well as broken.
ENV DOTNET_GCServer=1 \
    ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
COPY --from=build --chown=app:app /app/publish .
USER app
ENTRYPOINT ["dotnet", "Mediator.Api.dll"]
