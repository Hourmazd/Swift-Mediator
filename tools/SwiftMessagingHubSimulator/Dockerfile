FROM mcr.microsoft.com/dotnet/sdk:10.0.400 AS build
WORKDIR /src
COPY global.json .
COPY Directory.Build.props .
COPY Directory.Build.targets .
COPY src/Mediator.Core/Mediator.Core.csproj src/Mediator.Core/
COPY tools/SwiftMessagingHubSimulator/SwiftMessagingHubSimulator.csproj tools/SwiftMessagingHubSimulator/
RUN dotnet restore tools/SwiftMessagingHubSimulator/SwiftMessagingHubSimulator.csproj
COPY src/ src/
COPY tools/ tools/
RUN dotnet publish tools/SwiftMessagingHubSimulator/SwiftMessagingHubSimulator.csproj \
    -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS final
WORKDIR /app
ENV DOTNET_GCServer=1
COPY --from=build --chown=app:app /app/publish .
USER app
ENTRYPOINT ["dotnet", "SwiftMessagingHubSimulator.dll"]
