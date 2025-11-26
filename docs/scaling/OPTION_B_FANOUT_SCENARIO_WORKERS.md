# Option B: Fan-Out Scenario Workers with Aggregation

> **Scale Target**: 100K-500K records per batch, 5-20 scenarios per record
> **Processing Model**: Spawn independent worker per scenario, aggregate results
> **Complexity**: High
> **Latency**: Medium (fan-out overhead, but parallel scenario execution)

---

## Overview

This option spawns a separate worker grain for each (record, scenario) combination. For a batch of 40K records with 7 scenarios, this creates 280K independent work units that can be processed in parallel. Results are aggregated back per-record either through a dedicated aggregator grain or via database query.

### When to Choose This Option

- Scenario execution times vary significantly (some fast, some slow)
- Scenarios are I/O bound (external API calls, database lookups)
- Need to scale specific scenarios independently
- Want partial results available as scenarios complete
- Individual scenario failures shouldn't block other scenarios
- Results can be eventually consistent

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              API Layer                                       │
│                    POST /batch/{batchId}/run                                │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         BatchCoordinatorGrain                                │
│                         (1 per batch submission)                             │
│                                                                              │
│  Responsibilities:                                                           │
│  • Partition records                                                         │
│  • Distribute to Record Dispatcher grains                                    │
│  • Track overall progress                                                    │
│  • Trigger final aggregation                                                 │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
            ┌─────────────────────────┼─────────────────────────┐
            ▼                         ▼                         ▼
┌─────────────────────┐   ┌─────────────────────┐   ┌─────────────────────┐
│ RecordDispatcher    │   │ RecordDispatcher    │   │ RecordDispatcher    │
│ Grain (Partition 0) │   │ Grain (Partition 1) │   │ Grain (Partition N) │
│                     │   │                     │   │                     │
│ For each record:    │   │ For each record:    │   │ For each record:    │
│ • Fan-out to 7      │   │ • Fan-out to 7      │   │ • Fan-out to 7      │
│   ScenarioWorkers   │   │   ScenarioWorkers   │   │   ScenarioWorkers   │
└─────────────────────┘   └─────────────────────┘   └─────────────────────┘
            │                         │                         │
            ▼                         ▼                         ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                     ScenarioWorkerGrain [StatelessWorker]                    │
│                     280,000 independent work units (40K × 7)                 │
│                                                                              │
│  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐               │
│  │Worker   │ │Worker   │ │Worker   │ │Worker   │ │Worker   │               │
│  │Scenario1│ │Scenario2│ │Scenario3│ │Scenario4│ │Scenario5│ ...           │
│  │Record A │ │Record A │ │Record A │ │Record A │ │Record A │               │
│  └────┬────┘ └────┬────┘ └────┬────┘ └────┬────┘ └────┬────┘               │
│       │          │          │          │          │                        │
│       ▼          ▼          ▼          ▼          ▼                        │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    Individual Scenario Results                       │   │
│  │                    Persisted to ScenarioResult collection           │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                    ┌─────────────────┴─────────────────┐
                    ▼                                   ▼
        ┌───────────────────────┐           ┌───────────────────────┐
        │   OPTION 1: Grain     │           │   OPTION 2: Query     │
        │   Aggregation         │           │   Aggregation         │
        │                       │           │                       │
        │ RecordAggregatorGrain │           │ MongoDB Aggregation   │
        │ (per record)          │           │ Pipeline              │
        │                       │           │                       │
        │ • Waits for all 7     │           │ • Query all results   │
        │   scenario results    │           │   for record          │
        │ • Computes summary    │           │ • Group by recordId   │
        │ • Persists final      │           │ • Compute aggregates  │
        │   RecordResult        │           │ • Batch update        │
        └───────────────────────┘           └───────────────────────┘
```

---

## Data Model

### Extended Domain Entities

```csharp
// BatchProcessing.Domain/Models/ScenarioWorkUnit.cs
public class ScenarioWorkUnit
{
    public Guid Id { get; set; }
    public Guid BatchRunId { get; set; }
    public Guid SourceRecordId { get; set; }
    public Guid ScenarioId { get; set; }
    public ScenarioWorkStatus Status { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime? StartedAt { get; set; }
    public DateTime? CompletedAt { get; set; }
    public int RetryCount { get; set; }
    public string? LastError { get; set; }
}

public enum ScenarioWorkStatus
{
    Pending,
    InProgress,
    Completed,
    Failed,
    Cancelled
}

// BatchProcessing.Domain/Models/ScenarioResult.cs (standalone)
public class ScenarioResult
{
    public Guid Id { get; set; }
    public Guid BatchRunId { get; set; }
    public Guid SourceRecordId { get; set; }
    public Guid ScenarioId { get; set; }
    public string ScenarioName { get; set; }
    public int ScenarioVersion { get; set; }
    public ScenarioResultStatus Status { get; set; }
    public Dictionary<string, object> Outputs { get; set; } = new();
    public double? Score { get; set; }
    public string? Category { get; set; }
    public List<string> Warnings { get; set; } = new();
    public TimeSpan ExecutionTime { get; set; }
    public DateTime ProcessedAt { get; set; }
}

// BatchProcessing.Domain/Models/RecordResult.cs (aggregated view)
public class RecordResult
{
    public Guid Id { get; set; }
    public Guid BatchRunId { get; set; }
    public Guid SourceRecordId { get; set; }
    public RecordResultStatus Status { get; set; }
    public int TotalScenarios { get; set; }
    public int CompletedScenarios { get; set; }
    public int SuccessfulScenarios { get; set; }
    public int FailedScenarios { get; set; }
    public RecordSummary Summary { get; set; }
    public DateTime? AggregatedAt { get; set; }
}
```

### Grain Contracts

```csharp
// BatchProcessing.Abstractions/Grains/FanOut/IRecordDispatcherGrain.cs
public interface IRecordDispatcherGrain : IGrainWithGuidCompoundKey
{
    Task Initialize(DispatcherAssignment assignment);
    Task StartDispatching();
    Task<DispatcherProgress> GetProgress();
}

[GenerateSerializer]
public record DispatcherAssignment(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] int PartitionIndex,
    [property: Id(2)] List<Guid> RecordIds,
    [property: Id(3)] List<ScenarioConfig> Scenarios
);

// BatchProcessing.Abstractions/Grains/FanOut/IScenarioWorkerGrain.cs
public interface IScenarioWorkerGrain : IGrainWithStringKey
{
    Task<ScenarioExecutionResult> ExecuteScenario(ScenarioWorkRequest request);
}

[GenerateSerializer]
public record ScenarioWorkRequest(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] Guid RecordId,
    [property: Id(2)] SourceRecord Record,
    [property: Id(3)] ScenarioConfig Scenario
);

// BatchProcessing.Abstractions/Grains/FanOut/IRecordAggregatorGrain.cs
public interface IRecordAggregatorGrain : IGrainWithGuidCompoundKey
{
    Task NotifyScenarioComplete(Guid scenarioId, ScenarioResultSummary summary);
    Task<RecordAggregationStatus> GetStatus();
    Task ForceAggregate(); // Manual trigger if needed
}

[GenerateSerializer]
public record RecordAggregationStatus(
    [property: Id(0)] Guid RecordId,
    [property: Id(1)] int ExpectedScenarios,
    [property: Id(2)] int CompletedScenarios,
    [property: Id(3)] bool IsFullyAggregated,
    [property: Id(4)] RecordSummary? Summary
);
```

---

## Implementation

### RecordDispatcherGrain

```csharp
// BatchProcessing.Grains/FanOut/RecordDispatcherGrain.cs
public class RecordDispatcherGrain : Grain, IRecordDispatcherGrain
{
    private readonly ILogger<RecordDispatcherGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IOptions<BatchProcessingConfig> _config;

    private DispatcherAssignment? _assignment;
    private int _dispatchedCount;
    private int _completedCount;
    private readonly ConcurrentDictionary<Guid, RecordDispatchStatus> _recordStatus = new();

    public async Task Initialize(DispatcherAssignment assignment)
    {
        _assignment = assignment;

        // Initialize tracking for each record
        foreach (var recordId in assignment.RecordIds)
        {
            _recordStatus[recordId] = new RecordDispatchStatus
            {
                RecordId = recordId,
                TotalScenarios = assignment.Scenarios.Count,
                DispatchedScenarios = 0,
                CompletedScenarios = 0
            };
        }

        _logger.LogInformation(
            "Dispatcher {Partition}: Initialized with {Records} records × {Scenarios} scenarios = {Total} work units",
            assignment.PartitionIndex,
            assignment.RecordIds.Count,
            assignment.Scenarios.Count,
            assignment.RecordIds.Count * assignment.Scenarios.Count);
    }

    public async Task StartDispatching()
    {
        var batchId = this.GetPrimaryKey(out string partitionKey);

        // Load all records for this partition
        var records = await FetchRecords(_assignment!.RecordIds);

        // Process records in batches to control memory
        var recordBatchSize = _config.Value.DispatchBatchSize; // e.g., 100 records
        var recordBatches = records.Chunk(recordBatchSize);

        foreach (var recordBatch in recordBatches)
        {
            var fanOutTasks = new List<Task>();

            foreach (var record in recordBatch)
            {
                // Fan out to scenario workers for this record
                foreach (var scenario in _assignment.Scenarios)
                {
                    var workerKey = $"{batchId}:{record.Id}:{scenario.Id}";
                    var worker = GrainFactory.GetGrain<IScenarioWorkerGrain>(workerKey);

                    var request = new ScenarioWorkRequest(
                        BatchId: batchId,
                        RecordId: record.Id,
                        Record: record,
                        Scenario: scenario
                    );

                    // Fire and forget - worker handles its own persistence
                    fanOutTasks.Add(DispatchAndTrack(worker, request, record.Id, scenario.Id));
                    _dispatchedCount++;
                }
            }

            // Wait for this batch of fan-outs to complete
            // (This doesn't wait for processing, just dispatch confirmation)
            await Task.WhenAll(fanOutTasks);

            _logger.LogDebug(
                "Dispatcher {Partition}: Dispatched batch, total dispatched: {Count}",
                partitionKey, _dispatchedCount);
        }

        _logger.LogInformation(
            "Dispatcher {Partition}: All {Count} work units dispatched",
            partitionKey, _dispatchedCount);

        // Optionally wait for all scenarios to complete
        await WaitForCompletion();
    }

    private async Task DispatchAndTrack(
        IScenarioWorkerGrain worker,
        ScenarioWorkRequest request,
        Guid recordId,
        Guid scenarioId)
    {
        try
        {
            var result = await worker.ExecuteScenario(request);

            // Update tracking
            if (_recordStatus.TryGetValue(recordId, out var status))
            {
                Interlocked.Increment(ref status.CompletedScenarios);

                // Notify aggregator that this scenario is complete
                var aggregator = GrainFactory.GetGrain<IRecordAggregatorGrain>(
                    request.BatchId,
                    keyExtension: recordId.ToString());

                await aggregator.NotifyScenarioComplete(scenarioId, new ScenarioResultSummary(
                    scenarioId,
                    result.Success,
                    result.Score,
                    result.Category
                ));
            }

            Interlocked.Increment(ref _completedCount);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Failed to dispatch scenario {ScenarioId} for record {RecordId}",
                scenarioId, recordId);
        }
    }

    private async Task WaitForCompletion()
    {
        var batchId = this.GetPrimaryKey(out string partitionKey);
        var totalExpected = _assignment!.RecordIds.Count * _assignment.Scenarios.Count;

        // Poll for completion (or use Orleans Streams for push-based notification)
        var timeout = TimeSpan.FromMinutes(30);
        var started = DateTime.UtcNow;

        while (_completedCount < totalExpected)
        {
            if (DateTime.UtcNow - started > timeout)
            {
                _logger.LogWarning(
                    "Dispatcher {Partition}: Timeout waiting for completion. {Completed}/{Total}",
                    partitionKey, _completedCount, totalExpected);
                break;
            }

            await Task.Delay(1000);
        }

        _logger.LogInformation(
            "Dispatcher {Partition}: Completed {Completed}/{Total} work units",
            partitionKey, _completedCount, totalExpected);
    }
}
```

### ScenarioWorkerGrain

```csharp
// BatchProcessing.Grains/FanOut/ScenarioWorkerGrain.cs
[StatelessWorker(maxLocalWorkers: 100)]
public class ScenarioWorkerGrain : Grain, IScenarioWorkerGrain
{
    private readonly ILogger<ScenarioWorkerGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IScenarioExecutor _scenarioExecutor;

    public async Task<ScenarioExecutionResult> ExecuteScenario(ScenarioWorkRequest request)
    {
        var stopwatch = Stopwatch.StartNew();

        try
        {
            // Execute the single scenario
            var result = await _scenarioExecutor.ExecuteAsync(
                request.Record,
                request.Scenario);

            stopwatch.Stop();

            // Persist individual scenario result
            var scenarioResult = new ScenarioResult
            {
                Id = Guid.NewGuid(),
                BatchRunId = request.BatchId,
                SourceRecordId = request.RecordId,
                ScenarioId = request.Scenario.Id,
                ScenarioName = request.Scenario.Name,
                ScenarioVersion = request.Scenario.Version,
                Status = ScenarioResultStatus.Success,
                Outputs = result.Outputs,
                Score = result.Score,
                Category = result.Category,
                Warnings = result.Warnings,
                ExecutionTime = stopwatch.Elapsed,
                ProcessedAt = DateTime.UtcNow
            };

            await PersistScenarioResult(scenarioResult);

            return new ScenarioExecutionResult(
                Success: true,
                Score: result.Score,
                Category: result.Category,
                ErrorMessage: null
            );
        }
        catch (Exception ex)
        {
            stopwatch.Stop();

            _logger.LogError(ex,
                "Scenario {ScenarioId} failed for record {RecordId}",
                request.Scenario.Id, request.RecordId);

            // Persist failed result
            var failedResult = new ScenarioResult
            {
                Id = Guid.NewGuid(),
                BatchRunId = request.BatchId,
                SourceRecordId = request.RecordId,
                ScenarioId = request.Scenario.Id,
                ScenarioName = request.Scenario.Name,
                ScenarioVersion = request.Scenario.Version,
                Status = ScenarioResultStatus.Failed,
                Outputs = new() { ["error"] = ex.Message },
                ExecutionTime = stopwatch.Elapsed,
                ProcessedAt = DateTime.UtcNow
            };

            await PersistScenarioResult(failedResult);

            return new ScenarioExecutionResult(
                Success: false,
                Score: null,
                Category: null,
                ErrorMessage: ex.Message
            );
        }
        finally
        {
            DeactivateOnIdle();
        }
    }

    private async Task PersistScenarioResult(ScenarioResult result)
    {
        await using var context = _contextFactory.Create();
        context.ScenarioResults.Add(result);
        await context.SaveChangesAsync();
    }
}
```

### RecordAggregatorGrain (Option 1: Grain-Based Aggregation)

```csharp
// BatchProcessing.Grains/FanOut/RecordAggregatorGrain.cs
public class RecordAggregatorGrain : Grain, IRecordAggregatorGrain
{
    private readonly ILogger<RecordAggregatorGrain> _logger;
    private readonly ContextFactory _contextFactory;

    private Guid _batchId;
    private Guid _recordId;
    private int _expectedScenarios;
    private readonly ConcurrentDictionary<Guid, ScenarioResultSummary> _results = new();
    private bool _isAggregated;

    public override Task OnActivateAsync(CancellationToken ct)
    {
        _batchId = this.GetPrimaryKey(out string recordIdStr);
        _recordId = Guid.Parse(recordIdStr);

        // Load expected scenario count (could be passed during init or queried)
        // For now, assume we'll set it on first notification

        return base.OnActivateAsync(ct);
    }

    public Task Initialize(int expectedScenarios)
    {
        _expectedScenarios = expectedScenarios;
        return Task.CompletedTask;
    }

    public async Task NotifyScenarioComplete(Guid scenarioId, ScenarioResultSummary summary)
    {
        _results[scenarioId] = summary;

        _logger.LogDebug(
            "Record {RecordId}: Scenario {ScenarioId} complete. {Count}/{Expected}",
            _recordId, scenarioId, _results.Count, _expectedScenarios);

        // Check if all scenarios are complete
        if (_expectedScenarios > 0 && _results.Count >= _expectedScenarios && !_isAggregated)
        {
            await AggregateResults();
        }
    }

    public async Task ForceAggregate()
    {
        if (!_isAggregated)
        {
            await AggregateResults();
        }
    }

    private async Task AggregateResults()
    {
        _isAggregated = true;

        var successCount = _results.Values.Count(r => r.Success);
        var failedCount = _results.Values.Count(r => !r.Success);

        // Calculate aggregated summary across all scenarios
        var summary = new RecordSummary
        {
            TotalScenarios = _results.Count,
            SuccessfulScenarios = successCount,
            FailedScenarios = failedCount,
            AverageScore = _results.Values
                .Where(r => r.Score.HasValue)
                .Select(r => r.Score!.Value)
                .DefaultIfEmpty(0)
                .Average(),
            Categories = _results.Values
                .Where(r => r.Category != null)
                .GroupBy(r => r.Category)
                .ToDictionary(g => g.Key!, g => g.Count())
        };

        // Persist aggregated record result
        var recordResult = new RecordResult
        {
            Id = Guid.NewGuid(),
            BatchRunId = _batchId,
            SourceRecordId = _recordId,
            Status = failedCount == 0 ? RecordResultStatus.Success :
                     successCount == 0 ? RecordResultStatus.Failed :
                     RecordResultStatus.PartialSuccess,
            TotalScenarios = _results.Count,
            CompletedScenarios = _results.Count,
            SuccessfulScenarios = successCount,
            FailedScenarios = failedCount,
            Summary = summary,
            AggregatedAt = DateTime.UtcNow
        };

        await using var context = _contextFactory.Create();
        context.RecordResults.Add(recordResult);
        await context.SaveChangesAsync();

        _logger.LogInformation(
            "Record {RecordId}: Aggregation complete. {Success}/{Total} scenarios succeeded",
            _recordId, successCount, _results.Count);

        // Deactivate after aggregation is complete
        DeactivateOnIdle();
    }

    [ReadOnly]
    public Task<RecordAggregationStatus> GetStatus()
    {
        return Task.FromResult(new RecordAggregationStatus(
            RecordId: _recordId,
            ExpectedScenarios: _expectedScenarios,
            CompletedScenarios: _results.Count,
            IsFullyAggregated: _isAggregated,
            Summary: _isAggregated ? GetCurrentSummary() : null
        ));
    }
}
```

### Query-Based Aggregation (Option 2: Database Aggregation)

```csharp
// BatchProcessing.Grains/FanOut/BatchAggregationService.cs
public class BatchAggregationService : IBatchAggregationService
{
    private readonly IMongoCollection<ScenarioResult> _scenarioResults;
    private readonly IMongoCollection<RecordResult> _recordResults;
    private readonly ILogger<BatchAggregationService> _logger;

    public async Task AggregateRecordResults(Guid batchId, int expectedScenariosPerRecord)
    {
        _logger.LogInformation("Starting aggregation for batch {BatchId}", batchId);

        // MongoDB aggregation pipeline
        var pipeline = new BsonDocument[]
        {
            // Match all scenario results for this batch
            new("$match", new BsonDocument("BatchRunId", batchId)),

            // Group by source record
            new("$group", new BsonDocument
            {
                { "_id", "$SourceRecordId" },
                { "totalScenarios", new BsonDocument("$sum", 1) },
                { "successCount", new BsonDocument("$sum",
                    new BsonDocument("$cond", new BsonArray
                    {
                        new BsonDocument("$eq", new BsonArray { "$Status", "Success" }),
                        1,
                        0
                    })) },
                { "failedCount", new BsonDocument("$sum",
                    new BsonDocument("$cond", new BsonArray
                    {
                        new BsonDocument("$eq", new BsonArray { "$Status", "Failed" }),
                        1,
                        0
                    })) },
                { "avgScore", new BsonDocument("$avg", "$Score") },
                { "categories", new BsonDocument("$push", "$Category") },
                { "scenarioResults", new BsonDocument("$push", new BsonDocument
                {
                    { "scenarioId", "$ScenarioId" },
                    { "success", new BsonDocument("$eq", new BsonArray { "$Status", "Success" }) },
                    { "score", "$Score" },
                    { "category", "$Category" }
                }) }
            }),

            // Only include records with all scenarios complete
            new("$match", new BsonDocument("totalScenarios",
                new BsonDocument("$gte", expectedScenariosPerRecord))),

            // Transform to RecordResult format
            new("$project", new BsonDocument
            {
                { "_id", 0 },
                { "sourceRecordId", "$_id" },
                { "batchRunId", batchId },
                { "status", new BsonDocument("$cond", new BsonArray
                {
                    new BsonDocument("$eq", new BsonArray { "$failedCount", 0 }),
                    "Success",
                    new BsonDocument("$cond", new BsonArray
                    {
                        new BsonDocument("$eq", new BsonArray { "$successCount", 0 }),
                        "Failed",
                        "PartialSuccess"
                    })
                }) },
                { "totalScenarios", 1 },
                { "completedScenarios", "$totalScenarios" },
                { "successfulScenarios", "$successCount" },
                { "failedScenarios", "$failedCount" },
                { "summary", new BsonDocument
                {
                    { "averageScore", "$avgScore" },
                    { "categories", "$categories" }
                } },
                { "aggregatedAt", DateTime.UtcNow }
            })
        };

        // Execute aggregation and insert results
        var results = await _scenarioResults
            .Aggregate<BsonDocument>(pipeline)
            .ToListAsync();

        if (results.Any())
        {
            var recordResults = results.Select(doc =>
                BsonSerializer.Deserialize<RecordResult>(doc));

            await _recordResults.InsertManyAsync(recordResults);

            _logger.LogInformation(
                "Batch {BatchId}: Aggregated {Count} record results",
                batchId, results.Count);
        }
    }

    public async Task<List<Guid>> GetPendingRecords(Guid batchId, int expectedScenarios)
    {
        // Find records that don't have all scenarios complete yet
        var pipeline = new BsonDocument[]
        {
            new("$match", new BsonDocument("BatchRunId", batchId)),
            new("$group", new BsonDocument
            {
                { "_id", "$SourceRecordId" },
                { "count", new BsonDocument("$sum", 1) }
            }),
            new("$match", new BsonDocument("count",
                new BsonDocument("$lt", expectedScenarios))),
            new("$project", new BsonDocument("_id", 1))
        };

        var results = await _scenarioResults
            .Aggregate<BsonDocument>(pipeline)
            .ToListAsync();

        return results.Select(d => d["_id"].AsGuid).ToList();
    }
}
```

### BatchCoordinator with Fan-Out

```csharp
// BatchProcessing.Grains/FanOut/BatchCoordinatorGrain.cs
public class BatchCoordinatorGrain : Grain, IBatchCoordinatorGrain
{
    private readonly ILogger<BatchCoordinatorGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IBatchAggregationService _aggregationService;
    private readonly IOptions<BatchProcessingConfig> _config;

    private BatchRun? _batchRun;
    private List<ScenarioConfig> _scenarios = new();
    private IDisposable? _progressTimer;

    public async Task<BatchRunStatus> StartBatch(BatchRunRequest request)
    {
        var batchId = this.GetPrimaryKey();

        // Load scenarios
        _scenarios = await LoadScenarios(request.ScenarioIds);

        // Create batch run
        _batchRun = new BatchRun
        {
            Id = batchId,
            CreatedAt = DateTime.UtcNow,
            Status = BatchRunStatus.Running,
            TotalRecords = request.SourceRecordIds.Count,
            ScenarioIds = request.ScenarioIds
        };
        await PersistBatchRun();

        // Partition records
        var partitionSize = _config.Value.PartitionSize;
        var partitions = request.SourceRecordIds
            .Chunk(partitionSize)
            .Select((chunk, index) => (Index: index, RecordIds: chunk.ToList()))
            .ToList();

        _logger.LogInformation(
            "Batch {BatchId}: Starting fan-out. {Records} records × {Scenarios} scenarios = {Total} work units across {Partitions} partitions",
            batchId,
            request.SourceRecordIds.Count,
            _scenarios.Count,
            request.SourceRecordIds.Count * _scenarios.Count,
            partitions.Count);

        // Initialize all record aggregators
        await InitializeAggregators(request.SourceRecordIds, _scenarios.Count);

        // Start dispatchers
        var dispatchTasks = new List<Task>();
        foreach (var (index, recordIds) in partitions)
        {
            var dispatcher = GrainFactory.GetGrain<IRecordDispatcherGrain>(
                batchId, keyExtension: index.ToString());

            var assignment = new DispatcherAssignment(
                BatchId: batchId,
                PartitionIndex: index,
                RecordIds: recordIds,
                Scenarios: _scenarios
            );

            await dispatcher.Initialize(assignment);
            dispatchTasks.Add(dispatcher.StartDispatching());
        }

        // Start progress monitoring
        _progressTimer = RegisterTimer(
            MonitorProgress,
            null,
            TimeSpan.FromSeconds(5),
            TimeSpan.FromSeconds(5));

        // Wait for all dispatching to complete
        _ = WaitForCompletionAsync(dispatchTasks, partitions.Count);

        return _batchRun.Status;
    }

    private async Task InitializeAggregators(List<Guid> recordIds, int scenarioCount)
    {
        var batchId = this.GetPrimaryKey();

        // Initialize aggregators in batches
        var tasks = new List<Task>();
        foreach (var recordId in recordIds)
        {
            var aggregator = GrainFactory.GetGrain<IRecordAggregatorGrain>(
                batchId, keyExtension: recordId.ToString());
            tasks.Add(aggregator.Initialize(scenarioCount));

            // Batch the initialization calls
            if (tasks.Count >= 100)
            {
                await Task.WhenAll(tasks);
                tasks.Clear();
            }
        }
        await Task.WhenAll(tasks);
    }

    private async Task WaitForCompletionAsync(List<Task> dispatchTasks, int partitionCount)
    {
        var batchId = this.GetPrimaryKey();

        try
        {
            await Task.WhenAll(dispatchTasks);

            // Run database aggregation for any stragglers
            await _aggregationService.AggregateRecordResults(batchId, _scenarios.Count);

            // Check for incomplete records
            var pending = await _aggregationService.GetPendingRecords(batchId, _scenarios.Count);
            if (pending.Any())
            {
                _logger.LogWarning(
                    "Batch {BatchId}: {Count} records still pending aggregation",
                    batchId, pending.Count);

                // Force aggregate these records
                foreach (var recordId in pending)
                {
                    var aggregator = GrainFactory.GetGrain<IRecordAggregatorGrain>(
                        batchId, keyExtension: recordId.ToString());
                    await aggregator.ForceAggregate();
                }
            }

            _batchRun!.Status = BatchRunStatus.Completed;
            _batchRun.CompletedAt = DateTime.UtcNow;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Batch {BatchId} failed", batchId);
            _batchRun!.Status = BatchRunStatus.Failed;
        }
        finally
        {
            _progressTimer?.Dispose();
            await PersistBatchRun();
        }
    }

    private async Task MonitorProgress(object? state)
    {
        var batchId = this.GetPrimaryKey();

        await using var context = _contextFactory.Create();

        // Count completed scenario results
        var completedScenarios = await context.ScenarioResults
            .CountAsync(r => r.BatchRunId == batchId);

        var totalExpected = _batchRun!.TotalRecords * _scenarios.Count;
        var percentComplete = (double)completedScenarios / totalExpected * 100;

        _logger.LogInformation(
            "Batch {BatchId}: Progress {Percent:F1}% ({Completed}/{Total} scenario executions)",
            batchId, percentComplete, completedScenarios, totalExpected);
    }
}
```

---

## Configuration

```json
{
  "BatchProcessing": {
    "PartitionSize": 5000,
    "DispatchBatchSize": 100,
    "MaxConcurrentScenarioWorkers": 100,
    "AggregationMode": "Grain",
    "AggregationPollingIntervalMs": 5000,
    "ScenarioTimeoutSeconds": 60,
    "RetryCount": 3
  }
}
```

---

## Performance Characteristics

### Throughput Estimates

| Records | Scenarios | Work Units | Est. Time (100 workers) |
|---------|-----------|------------|-------------------------|
| 40,000 | 7 | 280,000 | ~3-5 minutes |
| 100,000 | 7 | 700,000 | ~8-12 minutes |
| 200,000 | 15 | 3,000,000 | ~30-45 minutes |

### Grain Count

| Records | Scenarios | Dispatcher Grains | Aggregator Grains | Worker Activations |
|---------|-----------|-------------------|-------------------|-------------------|
| 40,000 | 7 | 8 | 40,000 | 100 (pooled) |

### Memory Profile

- **Per Scenario Worker**: ~5-20KB (single scenario + record)
- **Per Aggregator**: ~1-5KB (tracking 7 summaries)
- **Per Dispatcher**: ~5-10MB (tracking partition)
- **Total for 40K**: ~300-500MB

---

## MongoDB Indexes

```javascript
// Essential indexes for fan-out pattern
db.ScenarioResult.createIndex({ "BatchRunId": 1, "SourceRecordId": 1, "ScenarioId": 1 }, { unique: true })
db.ScenarioResult.createIndex({ "BatchRunId": 1, "Status": 1 })
db.ScenarioResult.createIndex({ "SourceRecordId": 1 })

db.RecordResult.createIndex({ "BatchRunId": 1, "SourceRecordId": 1 }, { unique: true })
db.RecordResult.createIndex({ "BatchRunId": 1, "Status": 1 })
```

---

## Error Handling & Recovery

### Scenario-Level Retry

```csharp
// In ScenarioWorkerGrain
private async Task<ScenarioExecutionResult> ExecuteWithRetry(ScenarioWorkRequest request)
{
    var maxRetries = _config.Value.RetryCount;

    for (int attempt = 1; attempt <= maxRetries; attempt++)
    {
        try
        {
            return await _scenarioExecutor.ExecuteAsync(request.Record, request.Scenario);
        }
        catch (TransientException ex) when (attempt < maxRetries)
        {
            _logger.LogWarning(ex,
                "Scenario {ScenarioId} attempt {Attempt}/{Max} failed",
                request.Scenario.Id, attempt, maxRetries);

            await Task.Delay(TimeSpan.FromSeconds(Math.Pow(2, attempt)));
        }
    }

    throw new ScenarioExecutionException("Max retries exceeded");
}
```

### Dead Letter Handling

```csharp
// Track failed scenarios for manual review
public class FailedScenarioRecord
{
    public Guid Id { get; set; }
    public Guid BatchRunId { get; set; }
    public Guid SourceRecordId { get; set; }
    public Guid ScenarioId { get; set; }
    public string ErrorMessage { get; set; }
    public int AttemptCount { get; set; }
    public DateTime LastAttemptAt { get; set; }
    public FailedScenarioStatus Status { get; set; } // Pending, Retried, Abandoned
}
```

### Batch Recovery

```csharp
// API to retry failed scenarios
app.MapPost("/api/batch/{batchId}/retry-failed", async (
    IClusterClient client,
    Guid batchId) =>
{
    var coordinator = client.GetGrain<IBatchCoordinatorGrain>(batchId);
    return await coordinator.RetryFailedScenarios();
});
```

---

## Advantages

1. **Independent Scaling**: Each scenario type can scale independently
2. **Partial Results**: Results available as each scenario completes
3. **Fault Isolation**: One scenario failure doesn't block others
4. **Parallelism**: True parallel execution of all scenarios
5. **Scenario Flexibility**: Easy to add/remove scenarios without reprocessing

## Trade-offs

1. **Complexity**: More grains, more coordination
2. **Grain Count**: 40K aggregator grains for 40K records
3. **Eventual Consistency**: Results may be temporarily incomplete
4. **Aggregation Overhead**: Extra step to combine results
5. **Storage**: 7x more documents (one per scenario result)

---

## When to Evolve to Option C

Consider migrating to streaming if:
- Scale exceeds 500K records regularly
- Need real-time processing rather than batch
- Scenarios have external dependencies with high latency
- Results need to trigger downstream pipelines immediately
- Multi-stage scenario chains (scenario B depends on scenario A)
