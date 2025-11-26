# Option A: Inline Scenario Processing with Partitioned Coordinators

> **Scale Target**: 40K-200K records per batch, 5-15 scenarios per record
> **Processing Model**: Single worker processes all scenarios for a record inline
> **Complexity**: Medium
> **Latency**: Lowest (single grain activation per record)

---

## Overview

This option processes all scenarios for a single record within one worker grain activation. The worker loads the scenario configurations, executes each analysis, aggregates the results, and persists them atomically. This minimizes grain-to-grain communication and provides the simplest mental model.

### When to Choose This Option

- Scenario execution is CPU-bound (< 100ms per scenario)
- Scenarios share common data that would be expensive to re-fetch
- Strong consistency required (all 7 results succeed or fail together)
- Simpler operational model preferred
- Current scale is 40K-200K records

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              API Layer                                       │
│                    POST /batch/{batchId}/run                                │
│                    Body: { recordCount: 40000, scenarios: [...] }           │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         BatchCoordinatorGrain                                │
│                         (1 per batch submission)                             │
│                                                                              │
│  Responsibilities:                                                           │
│  • Validate batch request                                                    │
│  • Load and cache scenario configurations                                    │
│  • Partition records across PartitionCoordinators                           │
│  • Track overall batch progress                                              │
│  • Compute final batch-level aggregates                                      │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
            ┌─────────────────────────┼─────────────────────────┐
            ▼                         ▼                         ▼
┌─────────────────────┐   ┌─────────────────────┐   ┌─────────────────────┐
│PartitionCoordinator │   │PartitionCoordinator │   │PartitionCoordinator │
│    Grain (0)        │   │    Grain (1)        │   │    Grain (N)        │
│                     │   │                     │   │                     │
│ Records: 0-9,999    │   │ Records: 10K-19,999 │   │ Records: 30K-39,999 │
│                     │   │                     │   │                     │
│ • Fetches record    │   │ • Fetches record    │   │ • Fetches record    │
│   batch from DB     │   │   batch from DB     │   │   batch from DB     │
│ • Dispatches to     │   │ • Dispatches to     │   │ • Dispatches to     │
│   workers           │   │   workers           │   │   workers           │
│ • Tracks partition  │   │ • Tracks partition  │   │ • Tracks partition  │
│   progress          │   │   progress          │   │   progress          │
│ • Computes partial  │   │ • Computes partial  │   │ • Computes partial  │
│   aggregates        │   │   aggregates        │   │   aggregates        │
└─────────────────────┘   └─────────────────────┘   └─────────────────────┘
            │                         │                         │
            ▼                         ▼                         ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                        RecordWorkerGrain [StatelessWorker]                   │
│                        (Pooled, auto-scaled by Orleans)                      │
│                                                                              │
│  For each record:                                                            │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │ 1. Receive record + scenario configs                                   │ │
│  │ 2. For each scenario (1..7):                                           │ │
│  │    • Load scenario-specific rules/parameters                           │ │
│  │    • Execute analysis against record                                   │ │
│  │    • Capture result                                                    │ │
│  │ 3. Aggregate all 7 results into RecordAnalysisResult                   │ │
│  │ 4. Persist to database (single write with all scenario results)        │ │
│  │ 5. Return summary to PartitionCoordinator                              │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                              MongoDB                                         │
│                                                                              │
│  Collections:                                                                │
│  • BatchRun: { _id, status, totalRecords, scenarios[], createdAt, ... }    │
│  • RecordResult: { _id, batchId, recordId, scenarioResults[], ... }        │
│  • ScenarioConfig: { _id, name, rules[], parameters[], version }           │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Data Model

### Domain Entities

```csharp
// BatchProcessing.Domain/Models/BatchRun.cs
public class BatchRun
{
    public Guid Id { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime? CompletedAt { get; set; }
    public BatchRunStatus Status { get; set; }
    public int TotalRecords { get; set; }
    public int ProcessedRecords { get; set; }
    public List<Guid> ScenarioIds { get; set; } = new();
    public BatchRunAggregate? Aggregate { get; set; }
}

// BatchProcessing.Domain/Models/ScenarioConfig.cs
public class ScenarioConfig
{
    public Guid Id { get; set; }
    public string Name { get; set; }
    public int Version { get; set; }
    public Dictionary<string, object> Parameters { get; set; } = new();
    public List<ScenarioRule> Rules { get; set; } = new();
    public bool IsActive { get; set; }
}

// BatchProcessing.Domain/Models/RecordResult.cs
public class RecordResult
{
    public Guid Id { get; set; }
    public Guid BatchRunId { get; set; }
    public Guid SourceRecordId { get; set; }
    public DateTime ProcessedAt { get; set; }
    public RecordResultStatus Status { get; set; }
    public List<ScenarioResult> ScenarioResults { get; set; } = new();
    public RecordSummary Summary { get; set; }  // Aggregated across all scenarios
}

// BatchProcessing.Domain/Models/ScenarioResult.cs
public class ScenarioResult
{
    public Guid ScenarioId { get; set; }
    public string ScenarioName { get; set; }
    public int ScenarioVersion { get; set; }
    public ScenarioResultStatus Status { get; set; }
    public Dictionary<string, object> Outputs { get; set; } = new();
    public List<string> Warnings { get; set; } = new();
    public TimeSpan ExecutionTime { get; set; }
}
```

### Grain Contracts

```csharp
// BatchProcessing.Abstractions/Grains/Scenarios/IBatchCoordinatorGrain.cs
public interface IBatchCoordinatorGrain : IGrainWithGuidKey
{
    Task<BatchRunStatus> StartBatch(BatchRunRequest request);
    Task<BatchProgress> GetProgress();
    Task<BatchRunAggregate> GetResults();
    Task CancelBatch();
}

[GenerateSerializer]
public record BatchRunRequest(
    [property: Id(0)] List<Guid> SourceRecordIds,
    [property: Id(1)] List<Guid> ScenarioIds
);

[GenerateSerializer]
public record BatchProgress(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] BatchRunStatus Status,
    [property: Id(2)] int TotalRecords,
    [property: Id(3)] int ProcessedRecords,
    [property: Id(4)] int FailedRecords,
    [property: Id(5)] Dictionary<int, PartitionProgress> PartitionProgress
);

// BatchProcessing.Abstractions/Grains/Scenarios/IPartitionCoordinatorGrain.cs
public interface IPartitionCoordinatorGrain : IGrainWithGuidCompoundKey
{
    Task Initialize(PartitionAssignment assignment);
    Task StartProcessing();
    Task<PartitionProgress> GetProgress();
    Task<PartitionAggregate> GetPartialAggregate();
}

[GenerateSerializer]
public record PartitionAssignment(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] int PartitionIndex,
    [property: Id(2)] int StartIndex,
    [property: Id(3)] int RecordCount,
    [property: Id(4)] List<ScenarioConfig> Scenarios
);

// BatchProcessing.Abstractions/Grains/Scenarios/IRecordWorkerGrain.cs
public interface IRecordWorkerGrain : IGrainWithStringKey
{
    Task<RecordProcessingResult> ProcessRecord(RecordWorkItem workItem);
}

[GenerateSerializer]
public record RecordWorkItem(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] Guid RecordId,
    [property: Id(2)] SourceRecord Record,  // The actual data
    [property: Id(3)] List<ScenarioConfig> Scenarios
);

[GenerateSerializer]
public record RecordProcessingResult(
    [property: Id(0)] Guid RecordId,
    [property: Id(1)] bool Success,
    [property: Id(2)] List<ScenarioResultSummary> ScenarioSummaries,
    [property: Id(3)] string? ErrorMessage
);
```

---

## Implementation

### BatchCoordinatorGrain

```csharp
// BatchProcessing.Grains/Scenarios/BatchCoordinatorGrain.cs
public class BatchCoordinatorGrain : Grain, IBatchCoordinatorGrain
{
    private readonly ILogger<BatchCoordinatorGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IOptions<BatchProcessingConfig> _config;

    private BatchRun? _batchRun;
    private List<ScenarioConfig> _scenarios = new();
    private readonly Dictionary<int, PartitionProgress> _partitionProgress = new();
    private CancellationTokenSource? _cts;

    public BatchCoordinatorGrain(
        ILogger<BatchCoordinatorGrain> logger,
        ContextFactory contextFactory,
        IOptions<BatchProcessingConfig> config)
    {
        _logger = logger;
        _contextFactory = contextFactory;
        _config = config;
    }

    public async Task<BatchRunStatus> StartBatch(BatchRunRequest request)
    {
        var batchId = this.GetPrimaryKey();
        _cts = new CancellationTokenSource();

        // 1. Load and validate scenario configurations
        _scenarios = await LoadScenarios(request.ScenarioIds);
        if (_scenarios.Count == 0)
        {
            throw new InvalidOperationException("No valid scenarios found");
        }

        // 2. Create batch run record
        _batchRun = new BatchRun
        {
            Id = batchId,
            CreatedAt = DateTime.UtcNow,
            Status = BatchRunStatus.Initializing,
            TotalRecords = request.SourceRecordIds.Count,
            ScenarioIds = request.ScenarioIds
        };
        await PersistBatchRun();

        // 3. Partition records across coordinators
        var partitionSize = _config.Value.PartitionSize; // e.g., 10,000
        var partitionCount = (int)Math.Ceiling(request.SourceRecordIds.Count / (double)partitionSize);

        _logger.LogInformation(
            "Batch {BatchId}: Partitioning {RecordCount} records into {PartitionCount} partitions",
            batchId, request.SourceRecordIds.Count, partitionCount);

        // 4. Initialize partition coordinators
        var initTasks = new List<Task>();
        for (int i = 0; i < partitionCount; i++)
        {
            var startIndex = i * partitionSize;
            var count = Math.Min(partitionSize, request.SourceRecordIds.Count - startIndex);

            var partitionGrain = GrainFactory.GetGrain<IPartitionCoordinatorGrain>(
                batchId, keyExtension: i.ToString());

            var assignment = new PartitionAssignment(
                BatchId: batchId,
                PartitionIndex: i,
                StartIndex: startIndex,
                RecordCount: count,
                Scenarios: _scenarios
            );

            _partitionProgress[i] = new PartitionProgress(i, count, 0, 0, PartitionStatus.Pending);
            initTasks.Add(partitionGrain.Initialize(assignment));
        }
        await Task.WhenAll(initTasks);

        // 5. Start processing (fire and forget, track via progress)
        _batchRun.Status = BatchRunStatus.Running;
        await PersistBatchRun();

        _ = RunPartitionsAsync(partitionCount, _cts.Token);

        return _batchRun.Status;
    }

    private async Task RunPartitionsAsync(int partitionCount, CancellationToken ct)
    {
        var batchId = this.GetPrimaryKey();

        try
        {
            // Start all partitions in parallel
            var processTasks = new List<Task>();
            for (int i = 0; i < partitionCount; i++)
            {
                var partitionGrain = GrainFactory.GetGrain<IPartitionCoordinatorGrain>(
                    batchId, keyExtension: i.ToString());
                processTasks.Add(partitionGrain.StartProcessing());
            }

            await Task.WhenAll(processTasks);

            // All partitions complete - aggregate results
            await AggregateResults(partitionCount);

            _batchRun!.Status = BatchRunStatus.Completed;
            _batchRun.CompletedAt = DateTime.UtcNow;
        }
        catch (OperationCanceledException)
        {
            _batchRun!.Status = BatchRunStatus.Cancelled;
            _logger.LogInformation("Batch {BatchId} was cancelled", batchId);
        }
        catch (Exception ex)
        {
            _batchRun!.Status = BatchRunStatus.Failed;
            _logger.LogError(ex, "Batch {BatchId} failed", batchId);
        }
        finally
        {
            await PersistBatchRun();
        }
    }

    private async Task AggregateResults(int partitionCount)
    {
        var batchId = this.GetPrimaryKey();
        var partialAggregates = new List<PartitionAggregate>();

        for (int i = 0; i < partitionCount; i++)
        {
            var partitionGrain = GrainFactory.GetGrain<IPartitionCoordinatorGrain>(
                batchId, keyExtension: i.ToString());
            partialAggregates.Add(await partitionGrain.GetPartialAggregate());
        }

        // Combine partial aggregates into final result
        _batchRun!.Aggregate = CombineAggregates(partialAggregates);
        _batchRun.ProcessedRecords = partialAggregates.Sum(p => p.ProcessedCount);
    }

    private BatchRunAggregate CombineAggregates(List<PartitionAggregate> partials)
    {
        var totalProcessed = partials.Sum(p => p.ProcessedCount);
        var totalFailed = partials.Sum(p => p.FailedCount);

        // Combine scenario-level aggregates
        var scenarioAggregates = new Dictionary<Guid, ScenarioAggregate>();
        foreach (var partial in partials)
        {
            foreach (var (scenarioId, partialAgg) in partial.ScenarioAggregates)
            {
                if (!scenarioAggregates.TryGetValue(scenarioId, out var existing))
                {
                    scenarioAggregates[scenarioId] = partialAgg;
                }
                else
                {
                    // Merge aggregates (e.g., sum counts, combine averages)
                    scenarioAggregates[scenarioId] = MergeScenarioAggregates(existing, partialAgg);
                }
            }
        }

        return new BatchRunAggregate
        {
            TotalProcessed = totalProcessed,
            TotalFailed = totalFailed,
            TotalSucceeded = totalProcessed - totalFailed,
            ScenarioAggregates = scenarioAggregates,
            AverageProcessingTimeMs = partials.Average(p => p.AverageProcessingTimeMs)
        };
    }

    [ReadOnly]
    public Task<BatchProgress> GetProgress()
    {
        return Task.FromResult(new BatchProgress(
            BatchId: this.GetPrimaryKey(),
            Status: _batchRun?.Status ?? BatchRunStatus.Unknown,
            TotalRecords: _batchRun?.TotalRecords ?? 0,
            ProcessedRecords: _partitionProgress.Values.Sum(p => p.ProcessedCount),
            FailedRecords: _partitionProgress.Values.Sum(p => p.FailedCount),
            PartitionProgress: _partitionProgress
        ));
    }

    public async Task CancelBatch()
    {
        _cts?.Cancel();
        _batchRun!.Status = BatchRunStatus.Cancelling;
        await PersistBatchRun();
    }

    private async Task<List<ScenarioConfig>> LoadScenarios(List<Guid> scenarioIds)
    {
        await using var context = _contextFactory.Create();
        return await context.ScenarioConfigs
            .Where(s => scenarioIds.Contains(s.Id) && s.IsActive)
            .ToListAsync();
    }

    private async Task PersistBatchRun()
    {
        await using var context = _contextFactory.Create();
        var existing = await context.BatchRuns.FindAsync(_batchRun!.Id);
        if (existing == null)
        {
            context.BatchRuns.Add(_batchRun);
        }
        else
        {
            context.Entry(existing).CurrentValues.SetValues(_batchRun);
        }
        await context.SaveChangesAsync();
    }
}
```

### PartitionCoordinatorGrain

```csharp
// BatchProcessing.Grains/Scenarios/PartitionCoordinatorGrain.cs
public class PartitionCoordinatorGrain : Grain, IPartitionCoordinatorGrain
{
    private readonly ILogger<PartitionCoordinatorGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IOptions<BatchProcessingConfig> _config;

    private PartitionAssignment? _assignment;
    private int _processedCount;
    private int _failedCount;
    private readonly ConcurrentDictionary<Guid, ScenarioRunningAggregate> _scenarioAggregates = new();
    private readonly List<TimeSpan> _processingTimes = new();

    public async Task Initialize(PartitionAssignment assignment)
    {
        _assignment = assignment;

        // Initialize aggregates for each scenario
        foreach (var scenario in assignment.Scenarios)
        {
            _scenarioAggregates[scenario.Id] = new ScenarioRunningAggregate();
        }

        _logger.LogInformation(
            "Partition {PartitionIndex}: Initialized with {RecordCount} records, {ScenarioCount} scenarios",
            assignment.PartitionIndex, assignment.RecordCount, assignment.Scenarios.Count);
    }

    public async Task StartProcessing()
    {
        var batchId = this.GetPrimaryKey(out string partitionKey);
        var partitionIndex = int.Parse(partitionKey);

        _logger.LogInformation("Partition {PartitionIndex}: Starting processing", partitionIndex);

        // Fetch records for this partition
        var records = await FetchRecords();

        // Process in batches of WorkerBatchSize
        var workerBatchSize = _config.Value.WorkerBatchSize; // e.g., 50
        var batches = records.Chunk(workerBatchSize);

        foreach (var batch in batches)
        {
            var tasks = new List<Task<RecordProcessingResult>>();

            foreach (var record in batch)
            {
                // Create worker grain (stateless - Orleans pools these)
                var workerKey = $"{batchId}-{partitionIndex}-{record.Id}";
                var worker = GrainFactory.GetGrain<IRecordWorkerGrain>(workerKey);

                var workItem = new RecordWorkItem(
                    BatchId: batchId,
                    RecordId: record.Id,
                    Record: record,
                    Scenarios: _assignment!.Scenarios
                );

                tasks.Add(worker.ProcessRecord(workItem));
            }

            // Wait for batch to complete
            var results = await Task.WhenAll(tasks);

            // Update progress and aggregates
            foreach (var result in results)
            {
                if (result.Success)
                {
                    _processedCount++;
                    UpdateAggregates(result);
                }
                else
                {
                    _failedCount++;
                    _logger.LogWarning(
                        "Partition {PartitionIndex}: Record {RecordId} failed: {Error}",
                        partitionIndex, result.RecordId, result.ErrorMessage);
                }
            }

            // Notify parent of progress (fire and forget)
            _ = NotifyProgressAsync();
        }

        _logger.LogInformation(
            "Partition {PartitionIndex}: Completed. Processed: {Processed}, Failed: {Failed}",
            partitionIndex, _processedCount, _failedCount);
    }

    private void UpdateAggregates(RecordProcessingResult result)
    {
        foreach (var scenarioSummary in result.ScenarioSummaries)
        {
            if (_scenarioAggregates.TryGetValue(scenarioSummary.ScenarioId, out var agg))
            {
                agg.AddResult(scenarioSummary);
            }
        }
    }

    private async Task<List<SourceRecord>> FetchRecords()
    {
        await using var context = _contextFactory.Create();

        // Fetch records for this partition's range
        return await context.SourceRecords
            .OrderBy(r => r.Id)
            .Skip(_assignment!.StartIndex)
            .Take(_assignment.RecordCount)
            .ToListAsync();
    }

    [ReadOnly]
    public Task<PartitionProgress> GetProgress()
    {
        return Task.FromResult(new PartitionProgress(
            PartitionIndex: _assignment?.PartitionIndex ?? -1,
            TotalCount: _assignment?.RecordCount ?? 0,
            ProcessedCount: _processedCount,
            FailedCount: _failedCount,
            Status: DetermineStatus()
        ));
    }

    [ReadOnly]
    public Task<PartitionAggregate> GetPartialAggregate()
    {
        var scenarioAggs = _scenarioAggregates.ToDictionary(
            kvp => kvp.Key,
            kvp => kvp.Value.ToAggregate()
        );

        return Task.FromResult(new PartitionAggregate(
            PartitionIndex: _assignment?.PartitionIndex ?? -1,
            ProcessedCount: _processedCount,
            FailedCount: _failedCount,
            ScenarioAggregates: scenarioAggs,
            AverageProcessingTimeMs: _processingTimes.Count > 0
                ? _processingTimes.Average(t => t.TotalMilliseconds)
                : 0
        ));
    }
}
```

### RecordWorkerGrain (Inline Processing)

```csharp
// BatchProcessing.Grains/Scenarios/RecordWorkerGrain.cs
[StatelessWorker(maxLocalWorkers: 50)]
public class RecordWorkerGrain : Grain, IRecordWorkerGrain
{
    private readonly ILogger<RecordWorkerGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IScenarioExecutor _scenarioExecutor;

    public RecordWorkerGrain(
        ILogger<RecordWorkerGrain> logger,
        ContextFactory contextFactory,
        IScenarioExecutor scenarioExecutor)
    {
        _logger = logger;
        _contextFactory = contextFactory;
        _scenarioExecutor = scenarioExecutor;
    }

    public async Task<RecordProcessingResult> ProcessRecord(RecordWorkItem workItem)
    {
        var stopwatch = Stopwatch.StartNew();
        var scenarioResults = new List<ScenarioResult>();
        var scenarioSummaries = new List<ScenarioResultSummary>();

        try
        {
            // Process ALL scenarios inline for this record
            foreach (var scenario in workItem.Scenarios)
            {
                var scenarioStopwatch = Stopwatch.StartNew();

                try
                {
                    // Execute scenario analysis
                    var result = await _scenarioExecutor.ExecuteAsync(
                        workItem.Record,
                        scenario);

                    scenarioStopwatch.Stop();

                    scenarioResults.Add(new ScenarioResult
                    {
                        ScenarioId = scenario.Id,
                        ScenarioName = scenario.Name,
                        ScenarioVersion = scenario.Version,
                        Status = ScenarioResultStatus.Success,
                        Outputs = result.Outputs,
                        Warnings = result.Warnings,
                        ExecutionTime = scenarioStopwatch.Elapsed
                    });

                    scenarioSummaries.Add(new ScenarioResultSummary(
                        scenario.Id,
                        true,
                        result.Score,
                        result.Category
                    ));
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex,
                        "Scenario {ScenarioId} failed for record {RecordId}",
                        scenario.Id, workItem.RecordId);

                    scenarioResults.Add(new ScenarioResult
                    {
                        ScenarioId = scenario.Id,
                        ScenarioName = scenario.Name,
                        ScenarioVersion = scenario.Version,
                        Status = ScenarioResultStatus.Failed,
                        Outputs = new() { ["error"] = ex.Message },
                        ExecutionTime = scenarioStopwatch.Elapsed
                    });

                    scenarioSummaries.Add(new ScenarioResultSummary(
                        scenario.Id,
                        false,
                        null,
                        null
                    ));
                }
            }

            // Create aggregated record result
            var recordResult = new RecordResult
            {
                Id = Guid.NewGuid(),
                BatchRunId = workItem.BatchId,
                SourceRecordId = workItem.RecordId,
                ProcessedAt = DateTime.UtcNow,
                Status = scenarioResults.All(r => r.Status == ScenarioResultStatus.Success)
                    ? RecordResultStatus.Success
                    : RecordResultStatus.PartialSuccess,
                ScenarioResults = scenarioResults,
                Summary = CreateRecordSummary(scenarioResults)
            };

            // Persist all scenario results atomically
            await PersistResult(recordResult);

            stopwatch.Stop();

            return new RecordProcessingResult(
                RecordId: workItem.RecordId,
                Success: true,
                ScenarioSummaries: scenarioSummaries,
                ErrorMessage: null
            );
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to process record {RecordId}", workItem.RecordId);

            return new RecordProcessingResult(
                RecordId: workItem.RecordId,
                Success: false,
                ScenarioSummaries: scenarioSummaries,
                ErrorMessage: ex.Message
            );
        }
        finally
        {
            // Stateless workers should deactivate when idle
            DeactivateOnIdle();
        }
    }

    private RecordSummary CreateRecordSummary(List<ScenarioResult> results)
    {
        // Aggregate across all scenario results for this record
        var successCount = results.Count(r => r.Status == ScenarioResultStatus.Success);
        var avgExecutionTime = results.Average(r => r.ExecutionTime.TotalMilliseconds);

        // Custom aggregation logic based on scenario outputs
        // This is where you'd combine the 7 scenario results into a unified view

        return new RecordSummary
        {
            TotalScenarios = results.Count,
            SuccessfulScenarios = successCount,
            AverageExecutionTimeMs = avgExecutionTime,
            // Add domain-specific aggregations...
        };
    }

    private async Task PersistResult(RecordResult result)
    {
        await using var context = _contextFactory.Create();
        context.RecordResults.Add(result);
        await context.SaveChangesAsync();
    }
}
```

### Scenario Executor Service

```csharp
// BatchProcessing.Grains/Services/IScenarioExecutor.cs
public interface IScenarioExecutor
{
    Task<ScenarioExecutionResult> ExecuteAsync(
        SourceRecord record,
        ScenarioConfig scenario);
}

// BatchProcessing.Grains/Services/ScenarioExecutor.cs
public class ScenarioExecutor : IScenarioExecutor
{
    private readonly ILogger<ScenarioExecutor> _logger;
    private readonly IRuleEngine _ruleEngine;

    public async Task<ScenarioExecutionResult> ExecuteAsync(
        SourceRecord record,
        ScenarioConfig scenario)
    {
        var outputs = new Dictionary<string, object>();
        var warnings = new List<string>();

        // Execute each rule in the scenario
        foreach (var rule in scenario.Rules)
        {
            var ruleResult = await _ruleEngine.EvaluateAsync(record, rule, scenario.Parameters);

            outputs[rule.Name] = ruleResult.Value;

            if (ruleResult.Warnings.Any())
            {
                warnings.AddRange(ruleResult.Warnings);
            }
        }

        // Calculate final score/category based on outputs
        var score = CalculateScore(outputs, scenario);
        var category = DetermineCategory(score, scenario);

        return new ScenarioExecutionResult
        {
            Outputs = outputs,
            Warnings = warnings,
            Score = score,
            Category = category
        };
    }
}
```

---

## Configuration

```json
{
  "BatchProcessing": {
    "PartitionSize": 10000,
    "WorkerBatchSize": 50,
    "MaxConcurrentWorkers": 50,
    "ScenarioTimeoutSeconds": 30,
    "RetryCount": 3,
    "RetryDelayMs": 1000
  }
}
```

```csharp
// Program.cs
builder.Services.Configure<BatchProcessingConfig>(
    builder.Configuration.GetSection("BatchProcessing"));

builder.Services.AddScoped<IScenarioExecutor, ScenarioExecutor>();
builder.Services.AddScoped<IRuleEngine, RuleEngine>();
```

---

## Performance Characteristics

### Throughput Estimates

| Records | Scenarios | Total Executions | Est. Time (50 workers) |
|---------|-----------|------------------|------------------------|
| 40,000 | 7 | 280,000 | ~5-10 minutes |
| 100,000 | 7 | 700,000 | ~15-25 minutes |
| 200,000 | 10 | 2,000,000 | ~45-60 minutes |

### Scaling Factors

- **Workers**: 50 stateless workers per silo (configurable)
- **Partitions**: 4 partitions for 40K records (10K each)
- **Silos**: Linear scaling - add silos for more throughput

### Memory Profile

- **Per Worker**: ~10-50KB (scenario configs + record data)
- **Per Partition**: ~1-5MB (tracking state)
- **Per Batch**: ~10-20MB (coordinator + scenarios cached)

---

## Error Handling

### Retry Strategy

```csharp
// In RecordWorkerGrain
private async Task<ScenarioResult> ExecuteWithRetry(
    SourceRecord record,
    ScenarioConfig scenario,
    int maxRetries = 3)
{
    var attempt = 0;
    while (true)
    {
        try
        {
            attempt++;
            return await _scenarioExecutor.ExecuteAsync(record, scenario);
        }
        catch (TransientException ex) when (attempt < maxRetries)
        {
            _logger.LogWarning(ex,
                "Scenario {ScenarioId} attempt {Attempt} failed, retrying...",
                scenario.Id, attempt);

            await Task.Delay(TimeSpan.FromMilliseconds(
                Math.Pow(2, attempt) * _config.Value.RetryDelayMs));
        }
    }
}
```

### Partial Failure Handling

- Individual scenario failures don't fail the entire record
- Records with any successful scenarios are marked `PartialSuccess`
- Failed scenarios are logged with error details
- Batch continues even if some records fail

---

## Monitoring

### Key Metrics

```csharp
// Emit from PartitionCoordinatorGrain
_metrics.RecordProcessed(batchId, partitionIndex);
_metrics.ScenarioExecuted(scenarioId, executionTimeMs, success);
_metrics.RecordFailed(batchId, partitionIndex, errorType);

// Prometheus metrics example
batch_records_processed_total{batch_id, partition}
scenario_execution_duration_seconds{scenario_id}
batch_errors_total{batch_id, error_type}
```

### Progress API

```csharp
// GET /api/batch/{batchId}/progress
app.MapGet("/api/batch/{batchId}/progress", async (
    IClusterClient client,
    Guid batchId) =>
{
    var grain = client.GetGrain<IBatchCoordinatorGrain>(batchId);
    return await grain.GetProgress();
});
```

---

## Advantages

1. **Simplicity**: All scenario processing in one place
2. **Atomicity**: All 7 results saved together
3. **Efficiency**: Scenario configs loaded once per worker
4. **Consistency**: Record is either fully processed or not
5. **Debugging**: Clear execution path

## Trade-offs

1. **No Independent Scenario Scaling**: Can't scale one slow scenario independently
2. **Blocking**: Slow scenario blocks other scenarios for that record
3. **Memory**: All scenario configs loaded into each worker
4. **Recovery**: Must reprocess all scenarios if one fails mid-record

---

## When to Evolve to Option B or C

Consider migrating if:
- Individual scenarios need independent scaling
- Scenario execution times vary significantly (1ms vs 10s)
- Need to add scenarios without reprocessing entire records
- Results need to be available as each scenario completes
- Scale exceeds 200K records regularly
