FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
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
RUN addgroup --system --gid 1001 appgroup \
    && adduser --system --uid 1001 --gid 1001 --no-create-home --shell /bin/false appuser
ENV DOTNET_GCServer=1 \
    ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
COPY --from=build --chown=appuser:appgroup /app/publish .
USER appuser
ENTRYPOINT ["dotnet", "Mediator.Api.dll"]
