# syntax=docker/dockerfile:1
# Build from the repository root. The SDK stays in the build stage.
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY global.json ./
COPY src/ConferenceProFlow.Allocation.Worker/ConferenceProFlow.Allocation.Worker.csproj src/ConferenceProFlow.Allocation.Worker/
RUN dotnet restore src/ConferenceProFlow.Allocation.Worker/ConferenceProFlow.Allocation.Worker.csproj
COPY src/ConferenceProFlow.Allocation.Worker/ src/ConferenceProFlow.Allocation.Worker/
RUN dotnet publish src/ConferenceProFlow.Allocation.Worker/ConferenceProFlow.Allocation.Worker.csproj -c Release --no-restore -o /app/publish /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS final
WORKDIR /app
COPY --from=build /app/publish/ ./
USER $APP_UID
ENTRYPOINT ["dotnet", "ConferenceProFlow.Allocation.Worker.dll"]
