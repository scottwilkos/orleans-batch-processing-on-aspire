# Option C: Streaming Pipeline with Stage-Based Processing

> **Scale Target**: 500K+ records per batch, unlimited scenarios
> **Processing Model**: Stream-based pipeline with backpressure and exactly-once semantics
> **Complexity**: Very High
> **Latency**: Variable (optimized for throughput over latency)

---

## Overview

This option implements a fully reactive, stream-based processing pipeline. Records flow through processing stages as events, enabling massive parallelism with built-in backpressure. Each scenario can be an independent stage in the pipeline, allowing for complex scenario dependencies (e.g., Scenario B uses output from Scenario A).

### When to Choose This Option

- Processing 500K+ records regularly
- Scenarios have dependencies on each other (multi-stage pipelines)
- Need real-time streaming rather than batch jobs
- External service calls with unpredictable latency
- Results should trigger downstream systems immediately
- Need exactly-once processing guarantees
- Want to leverage Kafka/Event Hubs for durability and replay

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           INGESTION LAYER                                    │
│                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │                    RecordIngestionGrain                               │   │
│  │                    (per batch)                                        │   │
│  │                                                                       │   │
│  │  • Streams source records to "records-pending" topic                  │   │
│  │  • Backpressure-aware (throttles if pipeline backs up)               │   │
│  │  • Checkpoints progress for resume after failure                     │   │
│  │  • Emits: RecordPendingEvent { BatchId, RecordId, Record, Scenarios }│   │
│  └──────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
                    ┌─────────────────────────────────┐
                    │       Orleans Stream            │
                    │    "records-pending"            │
                    │    (Kafka/Event Hubs)           │
                    │    Partitions: 16               │
                    └─────────────────────────────────┘
                                      │
┌─────────────────────────────────────┼─────────────────────────────────────┐
│                                     ▼                                      │
│                        SCENARIO STAGE LAYER                                │
│                                                                            │
│   Each scenario = independent processing stage                             │
│   Can run in parallel OR in sequence (for dependencies)                   │
│                                                                            │
│  ┌────────────┐   ┌────────────┐   ┌────────────┐   ┌────────────┐       │
│  │ Stage 1    │   │ Stage 2    │   │ Stage 3    │   │ Stage N    │       │
│  │ Scenario A │   │ Scenario B │   │ Scenario C │   │ Scenario X │       │
│  │            │   │            │   │            │   │            │       │
│  │ [Stateless]│   │ [Stateless]│   │ [Stateless]│   │ [Stateless]│       │
│  │            │   │ Depends on │   │ Independent│   │            │       │
│  │            │   │ Stage 1    │   │            │   │            │       │
│  └─────┬──────┘   └─────┬──────┘   └─────┬──────┘   └─────┬──────┘       │
│        │                │                │                │               │
│        ▼                ▼                ▼                ▼               │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │              "scenario-results" stream (per scenario)             │    │
│  │                                                                   │    │
│  │  ScenarioResultEvent {                                           │    │
│  │    BatchId, RecordId, ScenarioId, Result, Timestamp              │    │
│  │  }                                                                │    │
│  └──────────────────────────────────────────────────────────────────┘    │
│                                      │                                    │
└──────────────────────────────────────┼────────────────────────────────────┘
                                       │
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                          AGGREGATION LAYER                                   │
│                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │               WindowedAggregatorGrain                                 │   │
│  │               (Tumbling/Sliding windows)                              │   │
│  │                                                                       │   │
│  │  • Subscribes to all "scenario-results" streams                      │   │
│  │  • Maintains running aggregates per record                           │   │
│  │  • Emits RecordCompleteEvent when all scenarios done                 │   │
│  │  • Windowed aggregation for batch-level stats                        │   │
│  └──────────────────────────────────────────────────────────────────────┘   │
│                                      │                                       │
│                                      ▼                                       │
│                    ┌─────────────────────────────────┐                      │
│                    │       Orleans Stream            │                      │
│                    │    "records-completed"          │                      │
│                    └─────────────────────────────────┘                      │
└─────────────────────────────────────┼───────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                             SINK LAYER                                       │
│                                                                              │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐   ┌─────────────┐     │
│  │ MongoDB     │   │ Redis       │   │ Webhook     │   │ Analytics   │     │
│  │ Sink        │   │ Sink        │   │ Sink        │   │ Sink        │     │
│  │             │   │             │   │             │   │             │     │
│  │ Final       │   │ Real-time   │   │ Notify      │   │ Stream to   │     │
│  │ Results     │   │ Progress    │   │ Downstream  │   │ Data Lake   │     │
│  └─────────────┘   └─────────────┘   └─────────────┘   └─────────────┘     │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Stream Topology

### Parallel Scenarios (Independent)

```
                    records-pending
                          │
           ┌──────────────┼──────────────┐
           ▼              ▼              ▼
      ┌─────────┐   ┌─────────┐   ┌─────────┐
      │Scenario │   │Scenario │   │Scenario │
      │   A     │   │   B     │   │   C     │
      └────┬────┘   └────┬────┘   └────┬────┘
           │              │              │
           └──────────────┼──────────────┘
                          ▼
                scenario-results-*
                          │
                          ▼
                   ┌───────────┐
                   │Aggregator │
                   └───────────┘
```

### Sequential Scenarios (Dependencies)

```
    records-pending
          │
          ▼
    ┌───────────┐
    │Scenario A │  (e.g., Risk Score)
    └─────┬─────┘
          │
          ▼
   scenario-a-results
          │
          ▼
    ┌───────────┐
    │Scenario B │  (e.g., Uses Risk Score to determine eligibility)
    └─────┬─────┘
          │
          ▼
   scenario-b-results
          │
          ▼
    ┌───────────┐
    │Scenario C │  (e.g., Uses eligibility to calculate pricing)
    └─────┬─────┘
          │
          ▼
   scenario-c-results
          │
          ▼
     ┌───────────┐
     │Aggregator │
     └───────────┘
```

### Hybrid (Some parallel, some sequential)

```
                    records-pending
                          │
         ┌────────────────┼────────────────┐
         ▼                │                ▼
   ┌───────────┐          │          ┌───────────┐
   │Scenario A │          │          │Scenario D │  (Independent)
   │(Risk)     │          │          │(Compliance)│
   └─────┬─────┘          │          └─────┬─────┘
         │                │                │
         ▼                │                │
  scenario-a-results      │                │
         │                │                │
    ┌────┴────┐           │                │
    ▼         ▼           │                │
┌───────┐ ┌───────┐       │                │
│Scen B │ │Scen C │       │                │
│(Elig) │ │(Price)│       │                │
└───┬───┘ └───┬───┘       │                │
    │         │           │                │
    └────┬────┘           │                │
         ▼                ▼                ▼
         └────────────────┼────────────────┘
                          │
                    ┌───────────┐
                    │Aggregator │
                    └───────────┘
```

---

## Data Model

### Stream Events

```csharp
// BatchProcessing.Abstractions/Events/StreamEvents.cs

[GenerateSerializer]
public abstract record StreamEvent
{
    [Id(0)] public Guid EventId { get; init; } = Guid.NewGuid();
    [Id(1)] public DateTime Timestamp { get; init; } = DateTime.UtcNow;
    [Id(2)] public Guid BatchId { get; init; }
}

[GenerateSerializer]
public record RecordPendingEvent : StreamEvent
{
    [Id(3)] public Guid RecordId { get; init; }
    [Id(4)] public SourceRecord Record { get; init; }
    [Id(5)] public List<Guid> ScenarioIds { get; init; } = new();
    [Id(6)] public int SequenceNumber { get; init; }
}

[GenerateSerializer]
public record ScenarioResultEvent : StreamEvent
{
    [Id(3)] public Guid RecordId { get; init; }
    [Id(4)] public Guid ScenarioId { get; init; }
    [Id(5)] public string ScenarioName { get; init; }
    [Id(6)] public bool Success { get; init; }
    [Id(7)] public Dictionary<string, object> Outputs { get; init; } = new();
    [Id(8)] public double? Score { get; init; }
    [Id(9)] public string? Category { get; init; }
    [Id(10)] public TimeSpan ExecutionTime { get; init; }
    [Id(11)] public string? ErrorMessage { get; init; }
}

[GenerateSerializer]
public record RecordCompletedEvent : StreamEvent
{
    [Id(3)] public Guid RecordId { get; init; }
    [Id(4)] public RecordResultStatus Status { get; init; }
    [Id(5)] public int TotalScenarios { get; init; }
    [Id(6)] public int SuccessfulScenarios { get; init; }
    [Id(7)] public RecordSummary Summary { get; init; }
}

[GenerateSerializer]
public record BatchCompletedEvent : StreamEvent
{
    [Id(3)] public int TotalRecords { get; init; }
    [Id(4)] public int SuccessfulRecords { get; init; }
    [Id(5)] public int FailedRecords { get; init; }
    [Id(6)] public BatchRunAggregate Aggregate { get; init; }
}
```

### Scenario Pipeline Configuration

```csharp
// BatchProcessing.Domain/Models/ScenarioPipeline.cs
public class ScenarioPipeline
{
    public Guid Id { get; set; }
    public string Name { get; set; }
    public List<ScenarioStage> Stages { get; set; } = new();
}

public class ScenarioStage
{
    public int Order { get; set; }
    public List<ScenarioConfig> Scenarios { get; set; } = new(); // Parallel within stage
    public List<Guid> DependsOnStages { get; set; } = new();     // Sequential dependencies
    public StageExecutionMode Mode { get; set; }
}

public enum StageExecutionMode
{
    Parallel,       // All scenarios in stage run concurrently
    Sequential,     // Scenarios run one after another
    FirstSuccess    // Stop after first successful scenario
}
```

---

## Implementation

### RecordIngestionGrain

```csharp
// BatchProcessing.Grains/Streaming/RecordIngestionGrain.cs
public class RecordIngestionGrain : Grain, IRecordIngestionGrain
{
    private readonly ILogger<RecordIngestionGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IOptions<StreamingConfig> _config;

    private IAsyncStream<RecordPendingEvent> _outputStream;
    private IngestionState _state;
    private CancellationTokenSource? _cts;

    public override async Task OnActivateAsync(CancellationToken ct)
    {
        var batchId = this.GetPrimaryKey();

        // Get output stream
        var streamProvider = this.GetStreamProvider("BatchProcessing");
        _outputStream = streamProvider.GetStream<RecordPendingEvent>(
            StreamId.Create("records-pending", batchId));

        // Load checkpoint state if resuming
        _state = await LoadCheckpoint() ?? new IngestionState();

        await base.OnActivateAsync(ct);
    }

    public async Task<IngestionStatus> StartIngestion(IngestionRequest request)
    {
        var batchId = this.GetPrimaryKey();
        _cts = new CancellationTokenSource();

        _state.TotalRecords = request.RecordIds.Count;
        _state.ScenarioIds = request.ScenarioIds;
        _state.Status = IngestionStatus.Running;

        _logger.LogInformation(
            "Batch {BatchId}: Starting ingestion of {Count} records",
            batchId, request.RecordIds.Count);

        // Start background ingestion
        _ = IngestRecordsAsync(request.RecordIds, _cts.Token);

        return _state.Status;
    }

    private async Task IngestRecordsAsync(List<Guid> recordIds, CancellationToken ct)
    {
        var batchId = this.GetPrimaryKey();
        var batchSize = _config.Value.IngestionBatchSize; // e.g., 100

        try
        {
            // Resume from checkpoint
            var startIndex = _state.IngestedCount;
            var remaining = recordIds.Skip(startIndex).ToList();

            foreach (var batch in remaining.Chunk(batchSize))
            {
                if (ct.IsCancellationRequested) break;

                // Check backpressure
                await WaitForBackpressure(ct);

                // Fetch records from database
                var records = await FetchRecords(batch.ToList());

                // Emit to stream
                foreach (var record in records)
                {
                    var evt = new RecordPendingEvent
                    {
                        BatchId = batchId,
                        RecordId = record.Id,
                        Record = record,
                        ScenarioIds = _state.ScenarioIds,
                        SequenceNumber = _state.IngestedCount
                    };

                    await _outputStream.OnNextAsync(evt);
                    _state.IngestedCount++;
                }

                // Checkpoint every N records
                if (_state.IngestedCount % _config.Value.CheckpointInterval == 0)
                {
                    await SaveCheckpoint();
                    _logger.LogDebug(
                        "Batch {BatchId}: Checkpoint at {Count}/{Total}",
                        batchId, _state.IngestedCount, _state.TotalRecords);
                }
            }

            _state.Status = IngestionStatus.Completed;
            _logger.LogInformation(
                "Batch {BatchId}: Ingestion complete. {Count} records emitted",
                batchId, _state.IngestedCount);
        }
        catch (OperationCanceledException)
        {
            _state.Status = IngestionStatus.Paused;
            _logger.LogInformation("Batch {BatchId}: Ingestion paused", batchId);
        }
        catch (Exception ex)
        {
            _state.Status = IngestionStatus.Failed;
            _state.LastError = ex.Message;
            _logger.LogError(ex, "Batch {BatchId}: Ingestion failed", batchId);
        }
        finally
        {
            await SaveCheckpoint();
        }
    }

    private async Task WaitForBackpressure(CancellationToken ct)
    {
        // Simple backpressure: check pending message count
        // In production, use stream provider's backpressure signals
        var maxPending = _config.Value.MaxPendingMessages;

        while (await GetPendingMessageCount() > maxPending && !ct.IsCancellationRequested)
        {
            _logger.LogDebug("Backpressure: waiting for consumers to catch up");
            await Task.Delay(100, ct);
        }
    }

    public async Task PauseIngestion()
    {
        _cts?.Cancel();
        await SaveCheckpoint();
    }

    public async Task ResumeIngestion()
    {
        if (_state.Status == IngestionStatus.Paused)
        {
            _cts = new CancellationTokenSource();
            var remainingIds = await GetRemainingRecordIds();
            _ = IngestRecordsAsync(remainingIds, _cts.Token);
        }
    }
}
```

### ScenarioStageGrain

```csharp
// BatchProcessing.Grains/Streaming/ScenarioStageGrain.cs
[StatelessWorker(maxLocalWorkers: 50)]
[ImplicitStreamSubscription("records-pending")]
public class ScenarioStageGrain : Grain, IScenarioStageGrain, IAsyncObserver<RecordPendingEvent>
{
    private readonly ILogger<ScenarioStageGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IScenarioExecutor _scenarioExecutor;
    private readonly IOptions<StreamingConfig> _config;

    private ScenarioConfig _scenarioConfig;
    private IAsyncStream<ScenarioResultEvent> _outputStream;
    private StreamSubscriptionHandle<RecordPendingEvent>? _subscriptionHandle;

    public override async Task OnActivateAsync(CancellationToken ct)
    {
        // Parse scenario ID from grain key
        var key = this.GetPrimaryKeyString();
        var parts = key.Split(':');
        var scenarioId = Guid.Parse(parts[0]);

        // Load scenario configuration
        _scenarioConfig = await LoadScenarioConfig(scenarioId);

        // Setup output stream for this scenario's results
        var streamProvider = this.GetStreamProvider("BatchProcessing");
        _outputStream = streamProvider.GetStream<ScenarioResultEvent>(
            StreamId.Create($"scenario-results-{scenarioId}", Guid.Empty));

        await base.OnActivateAsync(ct);
    }

    public async Task OnNextAsync(RecordPendingEvent evt, StreamSequenceToken? token)
    {
        // Check if this scenario applies to this record
        if (!evt.ScenarioIds.Contains(_scenarioConfig.Id))
        {
            return; // Skip - this scenario not requested for this record
        }

        var stopwatch = Stopwatch.StartNew();

        try
        {
            // Execute scenario
            var result = await _scenarioExecutor.ExecuteAsync(evt.Record, _scenarioConfig);

            stopwatch.Stop();

            // Emit result event
            var resultEvent = new ScenarioResultEvent
            {
                BatchId = evt.BatchId,
                RecordId = evt.RecordId,
                ScenarioId = _scenarioConfig.Id,
                ScenarioName = _scenarioConfig.Name,
                Success = true,
                Outputs = result.Outputs,
                Score = result.Score,
                Category = result.Category,
                ExecutionTime = stopwatch.Elapsed
            };

            await _outputStream.OnNextAsync(resultEvent);

            // Also persist to database (for queries)
            await PersistScenarioResult(resultEvent);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();

            _logger.LogError(ex,
                "Scenario {ScenarioId} failed for record {RecordId}",
                _scenarioConfig.Id, evt.RecordId);

            // Emit failure event
            var failEvent = new ScenarioResultEvent
            {
                BatchId = evt.BatchId,
                RecordId = evt.RecordId,
                ScenarioId = _scenarioConfig.Id,
                ScenarioName = _scenarioConfig.Name,
                Success = false,
                ExecutionTime = stopwatch.Elapsed,
                ErrorMessage = ex.Message
            };

            await _outputStream.OnNextAsync(failEvent);
            await PersistScenarioResult(failEvent);
        }
    }

    public Task OnCompletedAsync() => Task.CompletedTask;

    public Task OnErrorAsync(Exception ex)
    {
        _logger.LogError(ex, "Stream error in ScenarioStageGrain");
        return Task.CompletedTask;
    }
}
```

### DependentScenarioStageGrain (For Sequential Dependencies)

```csharp
// BatchProcessing.Grains/Streaming/DependentScenarioStageGrain.cs
[StatelessWorker(maxLocalWorkers: 50)]
public class DependentScenarioStageGrain : Grain, IDependentScenarioStageGrain
{
    private readonly ILogger<DependentScenarioStageGrain> _logger;
    private readonly IScenarioExecutor _scenarioExecutor;

    private ScenarioConfig _scenarioConfig;
    private Guid _dependsOnScenarioId;
    private IAsyncStream<ScenarioResultEvent> _inputStream;
    private IAsyncStream<ScenarioResultEvent> _outputStream;
    private StreamSubscriptionHandle<ScenarioResultEvent>? _subscriptionHandle;

    public override async Task OnActivateAsync(CancellationToken ct)
    {
        var key = this.GetPrimaryKeyString();
        var parts = key.Split(':');
        var scenarioId = Guid.Parse(parts[0]);
        _dependsOnScenarioId = Guid.Parse(parts[1]); // Depends on this scenario

        _scenarioConfig = await LoadScenarioConfig(scenarioId);

        var streamProvider = this.GetStreamProvider("BatchProcessing");

        // Subscribe to upstream scenario's results
        _inputStream = streamProvider.GetStream<ScenarioResultEvent>(
            StreamId.Create($"scenario-results-{_dependsOnScenarioId}", Guid.Empty));

        _subscriptionHandle = await _inputStream.SubscribeAsync(OnUpstreamResultAsync);

        // Output stream for this scenario
        _outputStream = streamProvider.GetStream<ScenarioResultEvent>(
            StreamId.Create($"scenario-results-{scenarioId}", Guid.Empty));

        await base.OnActivateAsync(ct);
    }

    private async Task OnUpstreamResultAsync(ScenarioResultEvent upstreamResult, StreamSequenceToken? token)
    {
        // Only process if upstream scenario succeeded
        if (!upstreamResult.Success)
        {
            // Propagate failure downstream
            var failEvent = new ScenarioResultEvent
            {
                BatchId = upstreamResult.BatchId,
                RecordId = upstreamResult.RecordId,
                ScenarioId = _scenarioConfig.Id,
                ScenarioName = _scenarioConfig.Name,
                Success = false,
                ErrorMessage = $"Upstream scenario {upstreamResult.ScenarioId} failed"
            };

            await _outputStream.OnNextAsync(failEvent);
            return;
        }

        var stopwatch = Stopwatch.StartNew();

        try
        {
            // Fetch original record (or could be passed through stream)
            var record = await FetchRecord(upstreamResult.RecordId);

            // Create enriched context with upstream results
            var enrichedContext = new ScenarioExecutionContext
            {
                Record = record,
                UpstreamResults = new Dictionary<Guid, Dictionary<string, object>>
                {
                    [upstreamResult.ScenarioId] = upstreamResult.Outputs
                }
            };

            // Execute this scenario with upstream data available
            var result = await _scenarioExecutor.ExecuteWithContextAsync(
                enrichedContext, _scenarioConfig);

            stopwatch.Stop();

            var resultEvent = new ScenarioResultEvent
            {
                BatchId = upstreamResult.BatchId,
                RecordId = upstreamResult.RecordId,
                ScenarioId = _scenarioConfig.Id,
                ScenarioName = _scenarioConfig.Name,
                Success = true,
                Outputs = result.Outputs,
                Score = result.Score,
                Category = result.Category,
                ExecutionTime = stopwatch.Elapsed
            };

            await _outputStream.OnNextAsync(resultEvent);
            await PersistScenarioResult(resultEvent);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();

            _logger.LogError(ex,
                "Dependent scenario {ScenarioId} failed for record {RecordId}",
                _scenarioConfig.Id, upstreamResult.RecordId);

            var failEvent = new ScenarioResultEvent
            {
                BatchId = upstreamResult.BatchId,
                RecordId = upstreamResult.RecordId,
                ScenarioId = _scenarioConfig.Id,
                ScenarioName = _scenarioConfig.Name,
                Success = false,
                ExecutionTime = stopwatch.Elapsed,
                ErrorMessage = ex.Message
            };

            await _outputStream.OnNextAsync(failEvent);
            await PersistScenarioResult(failEvent);
        }
    }
}
```

### WindowedAggregatorGrain

```csharp
// BatchProcessing.Grains/Streaming/WindowedAggregatorGrain.cs
[ImplicitStreamSubscription("scenario-results-*")]
public class WindowedAggregatorGrain : Grain, IWindowedAggregatorGrain
{
    private readonly ILogger<WindowedAggregatorGrain> _logger;
    private readonly ContextFactory _contextFactory;
    private readonly IOptions<StreamingConfig> _config;

    // Track pending aggregations per record
    private readonly ConcurrentDictionary<Guid, RecordAggregationState> _pendingRecords = new();

    // Windowed batch-level aggregation
    private readonly ConcurrentDictionary<Guid, BatchWindowState> _batchWindows = new();

    private IAsyncStream<RecordCompletedEvent> _recordCompletedStream;
    private IAsyncStream<BatchCompletedEvent> _batchCompletedStream;
    private IDisposable? _windowTimer;

    public override async Task OnActivateAsync(CancellationToken ct)
    {
        var streamProvider = this.GetStreamProvider("BatchProcessing");

        _recordCompletedStream = streamProvider.GetStream<RecordCompletedEvent>(
            StreamId.Create("records-completed", Guid.Empty));

        _batchCompletedStream = streamProvider.GetStream<BatchCompletedEvent>(
            StreamId.Create("batch-completed", Guid.Empty));

        // Subscribe to all scenario result streams
        await SubscribeToScenarioStreams(streamProvider);

        // Start window flush timer (e.g., every 10 seconds)
        _windowTimer = RegisterTimer(
            FlushWindows,
            null,
            TimeSpan.FromSeconds(10),
            TimeSpan.FromSeconds(10));

        await base.OnActivateAsync(ct);
    }

    private async Task SubscribeToScenarioStreams(IStreamProvider provider)
    {
        // In production, discover all scenario streams dynamically
        // or use a wildcard subscription if supported

        var scenarioIds = await GetActiveScenarioIds();

        foreach (var scenarioId in scenarioIds)
        {
            var stream = provider.GetStream<ScenarioResultEvent>(
                StreamId.Create($"scenario-results-{scenarioId}", Guid.Empty));

            await stream.SubscribeAsync(OnScenarioResultAsync);
        }
    }

    private async Task OnScenarioResultAsync(ScenarioResultEvent evt, StreamSequenceToken? token)
    {
        // Get or create record aggregation state
        var recordState = _pendingRecords.GetOrAdd(evt.RecordId, _ => new RecordAggregationState
        {
            RecordId = evt.RecordId,
            BatchId = evt.BatchId,
            ExpectedScenarios = GetExpectedScenarioCount(evt.BatchId),
            StartedAt = DateTime.UtcNow
        });

        // Add scenario result
        recordState.ScenarioResults[evt.ScenarioId] = evt;

        // Update batch window
        UpdateBatchWindow(evt);

        // Check if record is complete
        if (recordState.ScenarioResults.Count >= recordState.ExpectedScenarios)
        {
            await CompleteRecord(recordState);
            _pendingRecords.TryRemove(evt.RecordId, out _);
        }
    }

    private async Task CompleteRecord(RecordAggregationState state)
    {
        var successCount = state.ScenarioResults.Values.Count(r => r.Success);
        var failedCount = state.ScenarioResults.Values.Count(r => !r.Success);

        var summary = CreateRecordSummary(state.ScenarioResults.Values.ToList());

        var completedEvent = new RecordCompletedEvent
        {
            BatchId = state.BatchId,
            RecordId = state.RecordId,
            Status = failedCount == 0 ? RecordResultStatus.Success :
                     successCount == 0 ? RecordResultStatus.Failed :
                     RecordResultStatus.PartialSuccess,
            TotalScenarios = state.ScenarioResults.Count,
            SuccessfulScenarios = successCount,
            Summary = summary
        };

        // Emit to completed stream
        await _recordCompletedStream.OnNextAsync(completedEvent);

        // Persist final record result
        await PersistRecordResult(completedEvent);

        _logger.LogDebug(
            "Record {RecordId}: Aggregation complete. {Success}/{Total} scenarios succeeded",
            state.RecordId, successCount, state.ScenarioResults.Count);
    }

    private void UpdateBatchWindow(ScenarioResultEvent evt)
    {
        var window = _batchWindows.GetOrAdd(evt.BatchId, _ => new BatchWindowState
        {
            BatchId = evt.BatchId,
            WindowStartTime = DateTime.UtcNow
        });

        lock (window)
        {
            window.ProcessedScenarios++;
            if (evt.Success)
            {
                window.SuccessfulScenarios++;
                if (evt.Score.HasValue)
                {
                    window.ScoreSum += evt.Score.Value;
                    window.ScoreCount++;
                }
            }
            else
            {
                window.FailedScenarios++;
            }
        }
    }

    private async Task FlushWindows(object? state)
    {
        foreach (var (batchId, window) in _batchWindows.ToList())
        {
            // Check if batch is complete
            var isComplete = await IsBatchComplete(batchId);

            if (isComplete)
            {
                var completedEvent = new BatchCompletedEvent
                {
                    BatchId = batchId,
                    TotalRecords = await GetBatchRecordCount(batchId),
                    SuccessfulRecords = window.SuccessfulRecords,
                    FailedRecords = window.FailedRecords,
                    Aggregate = new BatchRunAggregate
                    {
                        TotalProcessed = window.ProcessedScenarios,
                        AverageScore = window.ScoreCount > 0 ? window.ScoreSum / window.ScoreCount : 0,
                        // ... other aggregates
                    }
                };

                await _batchCompletedStream.OnNextAsync(completedEvent);
                await PersistBatchResult(completedEvent);

                _batchWindows.TryRemove(batchId, out _);

                _logger.LogInformation(
                    "Batch {BatchId}: Completed with {Success}/{Total} successful records",
                    batchId, window.SuccessfulRecords, completedEvent.TotalRecords);
            }
        }
    }
}
```

### Sink Grains

```csharp
// BatchProcessing.Grains/Streaming/Sinks/MongoDbSinkGrain.cs
[ImplicitStreamSubscription("records-completed")]
public class MongoDbSinkGrain : Grain, IAsyncObserver<RecordCompletedEvent>
{
    private readonly IMongoCollection<RecordResult> _collection;
    private readonly List<RecordResult> _buffer = new();
    private readonly object _bufferLock = new();
    private IDisposable? _flushTimer;

    public override Task OnActivateAsync(CancellationToken ct)
    {
        // Flush buffer every 5 seconds or when buffer is full
        _flushTimer = RegisterTimer(
            FlushBuffer,
            null,
            TimeSpan.FromSeconds(5),
            TimeSpan.FromSeconds(5));

        return base.OnActivateAsync(ct);
    }

    public async Task OnNextAsync(RecordCompletedEvent evt, StreamSequenceToken? token)
    {
        var result = new RecordResult
        {
            Id = Guid.NewGuid(),
            BatchRunId = evt.BatchId,
            SourceRecordId = evt.RecordId,
            Status = evt.Status,
            TotalScenarios = evt.TotalScenarios,
            SuccessfulScenarios = evt.SuccessfulScenarios,
            FailedScenarios = evt.TotalScenarios - evt.SuccessfulScenarios,
            Summary = evt.Summary,
            AggregatedAt = DateTime.UtcNow
        };

        lock (_bufferLock)
        {
            _buffer.Add(result);

            // Flush if buffer is full
            if (_buffer.Count >= 100)
            {
                _ = FlushBuffer(null);
            }
        }
    }

    private async Task FlushBuffer(object? state)
    {
        List<RecordResult> toFlush;

        lock (_bufferLock)
        {
            if (_buffer.Count == 0) return;

            toFlush = _buffer.ToList();
            _buffer.Clear();
        }

        try
        {
            await _collection.InsertManyAsync(toFlush);
        }
        catch (Exception ex)
        {
            // On failure, add back to buffer for retry
            lock (_bufferLock)
            {
                _buffer.InsertRange(0, toFlush);
            }
            throw;
        }
    }
}

// BatchProcessing.Grains/Streaming/Sinks/RedisSinkGrain.cs
[ImplicitStreamSubscription("scenario-results-*")]
public class RedisSinkGrain : Grain, IAsyncObserver<ScenarioResultEvent>
{
    private readonly IDistributedCache _redis;

    public async Task OnNextAsync(ScenarioResultEvent evt, StreamSequenceToken? token)
    {
        // Update real-time progress counters
        var batchKey = $"batch:{evt.BatchId}";

        var tasks = new List<Task>
        {
            _redis.IncrementAsync($"{batchKey}:scenarios:processed"),
            _redis.IncrementAsync($"{batchKey}:records:{evt.RecordId}:scenarios"),
        };

        if (evt.Success)
        {
            tasks.Add(_redis.IncrementAsync($"{batchKey}:scenarios:success"));
        }
        else
        {
            tasks.Add(_redis.IncrementAsync($"{batchKey}:scenarios:failed"));
        }

        await Task.WhenAll(tasks);
    }
}

// BatchProcessing.Grains/Streaming/Sinks/WebhookSinkGrain.cs
[ImplicitStreamSubscription("batch-completed")]
public class WebhookSinkGrain : Grain, IAsyncObserver<BatchCompletedEvent>
{
    private readonly IHttpClientFactory _httpClientFactory;
    private readonly IOptions<WebhookConfig> _config;

    public async Task OnNextAsync(BatchCompletedEvent evt, StreamSequenceToken? token)
    {
        var client = _httpClientFactory.CreateClient("webhook");

        var payload = new
        {
            eventType = "batch.completed",
            batchId = evt.BatchId,
            timestamp = evt.Timestamp,
            totalRecords = evt.TotalRecords,
            successfulRecords = evt.SuccessfulRecords,
            failedRecords = evt.FailedRecords
        };

        foreach (var webhookUrl in _config.Value.Endpoints)
        {
            try
            {
                await client.PostAsJsonAsync(webhookUrl, payload);
            }
            catch (Exception ex)
            {
                // Log but don't fail the pipeline
                _logger.LogWarning(ex, "Failed to send webhook to {Url}", webhookUrl);
            }
        }
    }
}
```

---

## Stream Provider Configuration

### Kafka Configuration

```csharp
// Program.cs - Silo Configuration
siloBuilder.AddKafkaStreams("BatchProcessing")
    .WithOptions(options =>
    {
        options.BrokerList = configuration.GetSection("Kafka:Brokers").Get<string[]>();
        options.ConsumerGroupId = "orleans-batch-processor";
        options.ConsumeMode = ConsumeMode.LastCommittedMessage;
        options.PollTimeout = TimeSpan.FromMilliseconds(100);
        options.MessageMaxBytes = 1_000_000; // 1MB max message
    })
    .AddTopicConfiguration("records-pending", config =>
    {
        config.NumberOfPartitions = 16;
        config.ReplicationFactor = 3;
        config.RetentionMs = 7 * 24 * 60 * 60 * 1000; // 7 days
    })
    .AddTopicConfiguration("scenario-results-*", config =>
    {
        config.NumberOfPartitions = 8;
        config.ReplicationFactor = 3;
    })
    .AddTopicConfiguration("records-completed", config =>
    {
        config.NumberOfPartitions = 8;
        config.ReplicationFactor = 3;
    })
    .AddTopicConfiguration("batch-completed", config =>
    {
        config.NumberOfPartitions = 1;
        config.ReplicationFactor = 3;
    })
    .WithCheckpointer<KafkaCheckpointer>();
```

### Azure Event Hubs Configuration

```csharp
siloBuilder.AddEventHubStreams("BatchProcessing")
    .ConfigureEventHub(ob => ob.Configure(options =>
    {
        options.ConfigureEventHubConnection(
            configuration.GetConnectionString("EventHubs"),
            "batch-processing",
            "$Default");
    }))
    .UseAzureBlobCheckpointer(ob => ob.Configure(options =>
    {
        options.ConfigureBlobServiceClient(
            configuration.GetConnectionString("BlobStorage"));
        options.ContainerName = "batch-checkpoints";
    }));
```

---

## Exactly-Once Semantics with Outbox Pattern

```csharp
// BatchProcessing.Grains/Streaming/ExactlyOnceScenarioStageGrain.cs
[StatelessWorker]
public class ExactlyOnceScenarioStageGrain : Grain, IExactlyOnceScenarioStageGrain
{
    private readonly ApplicationContext _context;

    public async Task ProcessWithExactlyOnce(RecordPendingEvent evt)
    {
        // Check if already processed (idempotency)
        var existingResult = await _context.ScenarioResults
            .FirstOrDefaultAsync(r =>
                r.BatchRunId == evt.BatchId &&
                r.SourceRecordId == evt.RecordId &&
                r.ScenarioId == _scenarioConfig.Id);

        if (existingResult != null)
        {
            _logger.LogDebug(
                "Scenario {ScenarioId} already processed for record {RecordId}, skipping",
                _scenarioConfig.Id, evt.RecordId);
            return;
        }

        // Use transactional outbox pattern
        await using var transaction = await _context.Database.BeginTransactionAsync();

        try
        {
            // Execute scenario
            var result = await _scenarioExecutor.ExecuteAsync(evt.Record, _scenarioConfig);

            // Persist scenario result
            var scenarioResult = new ScenarioResultEntity
            {
                Id = Guid.NewGuid(),
                BatchRunId = evt.BatchId,
                SourceRecordId = evt.RecordId,
                ScenarioId = _scenarioConfig.Id,
                // ... other fields
            };
            _context.ScenarioResults.Add(scenarioResult);

            // Add to outbox (same transaction)
            var outboxMessage = new OutboxMessage
            {
                Id = Guid.NewGuid(),
                Topic = $"scenario-results-{_scenarioConfig.Id}",
                Payload = JsonSerializer.Serialize(new ScenarioResultEvent
                {
                    BatchId = evt.BatchId,
                    RecordId = evt.RecordId,
                    ScenarioId = _scenarioConfig.Id,
                    Success = true,
                    Outputs = result.Outputs,
                    // ... other fields
                }),
                CreatedAt = DateTime.UtcNow,
                Published = false
            };
            _context.OutboxMessages.Add(outboxMessage);

            await _context.SaveChangesAsync();
            await transaction.CommitAsync();
        }
        catch
        {
            await transaction.RollbackAsync();
            throw;
        }
    }
}

// Background service to publish outbox messages
public class OutboxPublisherService : BackgroundService
{
    private readonly IServiceProvider _serviceProvider;
    private readonly IStreamProvider _streamProvider;
    private readonly ILogger<OutboxPublisherService> _logger;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var scope = _serviceProvider.CreateScope();
                var context = scope.ServiceProvider.GetRequiredService<ApplicationContext>();

                var messages = await context.OutboxMessages
                    .Where(m => !m.Published)
                    .OrderBy(m => m.CreatedAt)
                    .Take(100)
                    .ToListAsync(ct);

                foreach (var message in messages)
                {
                    var stream = _streamProvider.GetStream<ScenarioResultEvent>(
                        StreamId.Create(message.Topic, Guid.Empty));

                    var evt = JsonSerializer.Deserialize<ScenarioResultEvent>(message.Payload)!;
                    await stream.OnNextAsync(evt);

                    message.Published = true;
                    message.PublishedAt = DateTime.UtcNow;
                }

                await context.SaveChangesAsync(ct);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error publishing outbox messages");
            }

            await Task.Delay(100, ct);
        }
    }
}
```

---

## Configuration

```json
{
  "Streaming": {
    "IngestionBatchSize": 100,
    "CheckpointInterval": 1000,
    "MaxPendingMessages": 10000,
    "WindowFlushIntervalSeconds": 10,
    "SinkBufferSize": 100,
    "SinkFlushIntervalSeconds": 5,
    "EnableExactlyOnce": true
  },
  "Kafka": {
    "Brokers": ["kafka-1:9092", "kafka-2:9092", "kafka-3:9092"],
    "ConsumerGroupId": "orleans-batch-processor"
  },
  "Webhooks": {
    "Endpoints": [
      "https://api.example.com/webhooks/batch-complete"
    ]
  }
}
```

---

## Performance Characteristics

### Throughput Estimates

| Records | Scenarios | Events/sec | Est. Time (16 partitions) |
|---------|-----------|------------|---------------------------|
| 100,000 | 7 | 50,000+ | ~2-3 minutes |
| 500,000 | 7 | 50,000+ | ~12-15 minutes |
| 1,000,000 | 10 | 50,000+ | ~30-40 minutes |

### Scaling Dimensions

| Dimension | How to Scale |
|-----------|--------------|
| Record throughput | Add Kafka partitions + Orleans silos |
| Scenario throughput | Add workers per scenario stage |
| Aggregation | Partition aggregators by batch ID |
| Sinks | Buffer size, parallel writes |

### Memory Profile

- **Per Stage Worker**: ~5-20KB (single record + scenario)
- **Aggregator**: ~10-50MB (pending record states)
- **Sinks**: ~1-5MB (write buffers)
- **Checkpoints**: ~1KB per partition

---

## Monitoring

### Kafka Metrics

```yaml
# Key metrics to monitor
- kafka_consumer_lag  # Messages behind
- kafka_producer_record_send_rate
- kafka_consumer_records_consumed_rate
- kafka_consumer_fetch_latency_avg
```

### Orleans Metrics

```csharp
// Custom metrics
_metrics.RecordIngested(batchId);
_metrics.ScenarioProcessed(scenarioId, executionTimeMs);
_metrics.RecordAggregated(batchId, recordId);
_metrics.BatchCompleted(batchId, totalRecords, durationMs);

// Prometheus format
batch_records_ingested_total{batch_id}
scenario_execution_duration_seconds{scenario_id}
aggregation_pending_records{batch_id}
batch_completion_duration_seconds{batch_id}
```

### Dashboard Queries

```csharp
// Real-time progress API
app.MapGet("/api/batch/{batchId}/progress", async (
    IDistributedCache redis,
    Guid batchId) =>
{
    var processed = await redis.GetAsync<int>($"batch:{batchId}:scenarios:processed");
    var success = await redis.GetAsync<int>($"batch:{batchId}:scenarios:success");
    var failed = await redis.GetAsync<int>($"batch:{batchId}:scenarios:failed");

    return new { processed, success, failed };
});
```

---

## Advantages

1. **Massive Scale**: Kafka handles millions of events
2. **Backpressure**: Built-in flow control
3. **Durability**: Events persisted, replayable
4. **Exactly-Once**: Achievable with outbox pattern
5. **Flexibility**: Easy to add/remove scenarios
6. **Real-Time**: Results stream as they complete
7. **Decoupling**: Stages are independent services

## Trade-offs

1. **Complexity**: Many moving parts
2. **Infrastructure**: Kafka/Event Hubs required
3. **Latency**: Higher than direct grain calls
4. **Debugging**: Distributed tracing essential
5. **Eventual Consistency**: Results not immediately queryable
6. **Learning Curve**: Team must understand streaming patterns

---

## Migration Path

### From Option A/B to Option C

1. **Phase 1**: Add Kafka infrastructure alongside existing system
2. **Phase 2**: Implement ingestion grain to emit events
3. **Phase 3**: Create scenario stage grains subscribing to streams
4. **Phase 4**: Add aggregation layer
5. **Phase 5**: Migrate sinks to stream-based
6. **Phase 6**: Deprecate direct grain-to-grain calls
7. **Phase 7**: Remove old coordinator grains

### Hybrid Approach

Keep Option A/B for small batches (< 50K), use Option C for large batches:

```csharp
public async Task<BatchRunStatus> StartBatch(BatchRunRequest request)
{
    if (request.RecordCount < 50_000)
    {
        // Use Option A inline processing
        return await StartInlineBatch(request);
    }
    else
    {
        // Use Option C streaming pipeline
        return await StartStreamingBatch(request);
    }
}
```
