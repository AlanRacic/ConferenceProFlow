# syntax=docker/dockerfile:1
# Build from the repository root. The SDK stays in the build stage.
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY global.json ./
COPY src/ConferenceProFlow.Registration.Api/ConferenceProFlow.Registration.Api.csproj src/ConferenceProFlow.Registration.Api/
RUN dotnet restore src/ConferenceProFlow.Registration.Api/ConferenceProFlow.Registration.Api.csproj
COPY src/ConferenceProFlow.Registration.Api/ src/ConferenceProFlow.Registration.Api/
RUN dotnet publish src/ConferenceProFlow.Registration.Api/ConferenceProFlow.Registration.Api.csproj -c Release --no-restore -o /app/publish /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app
COPY --from=build /app/publish/ ./
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
USER $APP_UID
ENTRYPOINT ["dotnet", "ConferenceProFlow.Registration.Api.dll"]
