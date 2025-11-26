# Orleans Batch Processing on Aspire

## Project Overview

Distributed batch processing system using Microsoft Orleans (actor framework) and .NET Aspire (infrastructure orchestration). Demonstrates the Governor-Worker pattern for throttled concurrent processing with MongoDB persistence and Redis clustering.

## Architecture

**Governor-Worker Pattern:**
- `EngineGovernorGrain` - Controls max concurrent engines (configurable, default 5)
- `EngineGrain` - Orchestrates a single batch run, coordinates workers
- `EngineWorkerGrain` - Stateless workers processing individual records
- `BatchProcessManagerGrain` - Maintains history and aggregates results

**Data Flow:** Blazor UI → API Service → EngineGrain → Workers → MongoDB

## Project Structure

```
BatchProcessing.AppHost/        # Aspire orchestrator (entry point)
BatchProcessing.EngineServer/   # Orleans silo hosting all grains
BatchProcessing.ApiService/     # REST API (Orleans client)
BatchProcessing.Web/            # Blazor frontend
BatchProcessing.Grains/         # Grain implementations
BatchProcessing.Abstractions/   # Interfaces and DTOs
BatchProcessing.Domain/         # EF Core + MongoDB context
BatchProcessing.Shared/         # Enums
BatchProcessing.Dashboard/      # Orleans Dashboard host
BatchProcessing.ServiceDefaults/# Shared infra (telemetry, health)
```

## Technology Stack

- .NET 9.0
- Microsoft Orleans 9.2.1
- .NET Aspire 9.5.1
- MongoDB (data store via MongoDB.EntityFrameworkCore 8.3.0)
- Redis (Orleans clustering)
- Blazor Server (UI)
- OpenTelemetry 1.10.0
- OrleansDashboard 8.2.0

## Commands

```bash
# Build
dotnet build

# Run (starts all services via Aspire)
dotnet run --project BatchProcessing.AppHost

# Run specific project
dotnet run --project BatchProcessing.EngineServer
```

## Configuration

Engine settings in `BatchProcessing.EngineServer/appsettings.json`:
```json
{
  "Engine": {
    "WorkerCount": 10,
    "MaxActiveEngine": 2
  }
}
```

## API Endpoints

- `POST /batchProcessing/{records}` - Start batch processing
- `GET /batchProcessing/{id}/status` - Get batch status
- `GET /batchProcessing` - List all batches
- `GET /batchProcessing/{id}` - Get batch with results

## Orleans Grain Conventions

- `IGrainWithGuidKey` - EngineGrain (one per batch)
- `IGrainWithIntegerKey` - Governor, Manager (singletons, key 0)
- `IGrainWithStringKey` - Workers (keyed `{engineId}-{workerIndex}`)
- `[ReadOnly]` attribute for query methods
- `[GenerateSerializer]` on DTOs
- `@StatelessWorker` for pooled workers

## Key Files

- `BatchProcessing.AppHost/Program.cs` - Service orchestration
- `BatchProcessing.Grains/EngineGrain.cs` - Main processing logic
- `BatchProcessing.Grains/EngineGovernorGrain.cs` - Throttling logic
- `BatchProcessing.Domain/ApplicationContext.cs` - MongoDB context
- `BatchProcessing.Web/Components/Pages/Engine.razor` - UI

## Testing

No dedicated test project. Uses Bogus library for fake data generation and simulated processing delays (125-275ms).

## Notes

- Background processing uses `_backgroundTask` with cancellation support
- Bulk inserts via direct MongoDB client API
- UI polls status every 1 second
- Services discovered via Aspire `https+http://` scheme
