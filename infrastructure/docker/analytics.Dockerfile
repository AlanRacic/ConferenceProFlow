# syntax=docker/dockerfile:1
# Build from the repository root. The SDK stays in the build stage.
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY global.json ./
COPY src/ConferenceProFlow.Analytics.Worker/ConferenceProFlow.Analytics.Worker.csproj src/ConferenceProFlow.Analytics.Worker/
RUN dotnet restore src/ConferenceProFlow.Analytics.Worker/ConferenceProFlow.Analytics.Worker.csproj
COPY src/ConferenceProFlow.Analytics.Worker/ src/ConferenceProFlow.Analytics.Worker/
RUN dotnet publish src/ConferenceProFlow.Analytics.Worker/ConferenceProFlow.Analytics.Worker.csproj -c Release --no-restore -o /app/publish /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS final
WORKDIR /app
COPY --from=build /app/publish/ ./
USER $APP_UID
ENTRYPOINT ["dotnet", "ConferenceProFlow.Analytics.Worker.dll"]
