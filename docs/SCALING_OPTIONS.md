# Batch Engine Scaling Options

> **Status**: Architectural Analysis
> **Date**: 2025-11-26
> **Context**: Options for scaling the Governor-Worker batch processing pattern to handle millions of records

---

## Executive Summary

This document presents three architectural options for scaling the batch engine simulator from its current design (thousands of records) to massive scale (millions of records). Each option represents a different trade-off between complexity, performance, and operational characteristics.

| Option | Scale Target | Complexity | Key Change |
|--------|-------------|------------|------------|
| **Option A** | 100K-1M records | Medium | Hierarchical Fan-Out with Streaming |
| **Option B** | 1M-10M records | High | Event-Sourced CQRS with Partitioned Processing |
| **Option C** | 10M+ records | Very High | Fully Reactive Stream Processing Pipeline |

---

## Current Architecture Analysis

### What We Have Today

```
┌─────────────────────────────────────────────────────────────────┐
│                        API Request                               │
│                     POST /batchProcessing/N                      │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                      EngineGrain (1 per batch)                   │
│  • Creates ALL records upfront (memory spike)                    │
│  • Asks Governor for permission                                  │
│  • Fetches batches of WorkerCount items                         │
│  • Spawns workers, waits for completion                         │
│  • Computes aggregates in-memory                                │
└─────────────────────────────────────────────────────────────────┘
                                │
              ┌─────────────────┼─────────────────┐
              ▼                 ▼                 ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│EngineWorkerGrain │ │EngineWorkerGrain │ │EngineWorkerGrain │
│  [StatelessWorker]│ │  [StatelessWorker]│ │  [StatelessWorker]│
│  • Process 1 item │ │  • Process 1 item │ │  • Process 1 item │
│  • Update DB      │ │  • Update DB      │ │  • Update DB      │
└──────────────────┘ └──────────────────┘ └──────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                  EngineGovernorGrain (Singleton)                 │
│  • Limits concurrent engines (MaxActiveEngine)                   │
│  • FIFO ordering by creation time                               │
│  • Linear queue searches O(n)                                   │
└─────────────────────────────────────────────────────────────────┘
```

### Current Bottlenecks

1. **Memory**: All records generated upfront before persistence
2. **Single Coordinator**: One EngineGrain orchestrates entire batch
3. **Sequential Batching**: Wait for all workers → fetch next batch → repeat
4. **In-Memory Aggregation**: Loads all records for final computation
5. **Governor Bottleneck**: Single grain, linear searches, no cleanup

### Current Scale Limits

| Metric | Current Limit | Reason |
|--------|--------------|--------|
| Records per batch | ~50,000 | Memory spike during generation |
| Concurrent batches | 2-5 | Governor MaxActiveEngine |
| Throughput | ~1,000 rec/sec | Sequential batch processing |
| Aggregation | ~100,000 records | In-memory query |

---

## Option A: Hierarchical Fan-Out with Streaming

### Overview

Add an intermediate "SubEngine" tier that partitions work, enabling parallel processing of batch segments while maintaining the familiar grain-based coordination model.

**Scale Target**: 100,000 - 1,000,000 records per batch

### Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        API Request                               │
│                   POST /batchProcessing/1M                       │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                   EngineGrain (Coordinator)                      │
│  • Streams record generation (no memory spike)                   │
│  • Partitions work into SubEngine segments                      │
│  • Aggregates partial results from SubEngines                   │
└─────────────────────────────────────────────────────────────────┘
                                │
         ┌──────────────────────┼──────────────────────┐
         ▼                      ▼                      ▼
┌─────────────────┐   ┌─────────────────┐   ┌─────────────────┐
│ SubEngineGrain  │   │ SubEngineGrain  │   │ SubEngineGrain  │
│ (Partition 0)   │   │ (Partition 1)   │   │ (Partition N)   │
│ Records 0-99K   │   │ Records 100-199K│   │ Records N*100K  │
│ • Local batching│   │ • Local batching│   │ • Local batching│
│ • Partial aggs  │   │ • Partial aggs  │   │ • Partial aggs  │
└─────────────────┘   └─────────────────┘   └─────────────────┘
         │                      │                      │
         ▼                      ▼                      ▼
   ┌─────────┐            ┌─────────┐            ┌─────────┐
   │Workers  │            │Workers  │            │Workers  │
   │Pool     │            │Pool     │            │Pool     │
   └─────────┘            └─────────┘            └─────────┘
```

### Key Changes

#### 1. Streaming Record Generation

Replace upfront generation with `IAsyncEnumerable`:

```csharp
// BatchProcessing.Grains/Services/BogusService.cs
public static class BogusService
{
    public static async IAsyncEnumerable<BatchProcessItem[]> GenerateInBatches(
        Guid batchId,
        int totalRecords,
        int batchSize = 1000,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        var faker = CreateFaker(batchId);
        int generated = 0;

        while (generated < totalRecords && !ct.IsCancellationRequested)
        {
            int count = Math.Min(batchSize, totalRecords - generated);
            yield return faker.Generate(count).ToArray();
            generated += count;

            // Allow other work to proceed
            await Task.Yield();
        }
    }
}
```

#### 2. SubEngine Grain for Partitioned Processing

```csharp
// New: BatchProcessing.Grains/SubEngineGrain.cs
public interface ISubEngineGrain : IGrainWithGuidCompoundKey
{
    Task ProcessPartition(int startIndex, int count);
    Task<PartialAggregateResult> GetPartialAggregate();
}

[KeepAlive] // Keep alive during batch processing
public class SubEngineGrain : Grain, ISubEngineGrain
{
    private readonly ContextFactory _contextFactory;
    private int _processedCount;
    private PartialAggregateResult _partialResult;

    public async Task ProcessPartition(int startIndex, int count)
    {
        var batchId = this.GetPrimaryKey(out string partitionKey);
        var partitionIndex = int.Parse(partitionKey);

        // Process in worker batches
        var workerCount = 50; // Configurable
        var processed = 0;

        while (processed < count)
        {
            var batch = await GetNextBatch(batchId, workerCount);
            if (!batch.Any()) break;

            // Fan-out to workers
            var tasks = batch.Select(item =>
                GrainFactory.GetGrain<IEngineWorkerGrain>(
                    $"{batchId}-{partitionIndex}-{item.Id}")
                .DoWork(item.Id));

            await Task.WhenAll(tasks);
            processed += batch.Count;
            _processedCount = processed;

            // Update partial aggregates incrementally
            await UpdatePartialAggregate(batch);
        }
    }

    [ReadOnly]
    public Task<PartialAggregateResult> GetPartialAggregate()
    {
        return Task.FromResult(_partialResult);
    }
}
```

#### 3. Coordinator with Parallel SubEngines

```csharp
// Modified: BatchProcessing.Grains/EngineGrain.cs
public async Task RunAnalysis(int recordsToSimulate)
{
    // Stream records to database (no memory spike)
    await StreamRecordsToDatabase(recordsToSimulate);

    // Partition work across SubEngines
    var partitionSize = 100_000;
    var partitionCount = (int)Math.Ceiling(recordsToSimulate / (double)partitionSize);

    var subEngineTasks = new List<Task>();
    for (int i = 0; i < partitionCount; i++)
    {
        var subEngine = GrainFactory.GetGrain<ISubEngineGrain>(
            this.GetPrimaryKey(),
            keyExtension: i.ToString());

        var start = i * partitionSize;
        var count = Math.Min(partitionSize, recordsToSimulate - start);

        subEngineTasks.Add(subEngine.ProcessPartition(start, count));
    }

    // Process partitions in parallel
    await Task.WhenAll(subEngineTasks);

    // Aggregate partial results
    await AggregatePartialResults(partitionCount);
}

private async Task AggregatePartialResults(int partitionCount)
{
    var partialResults = new List<PartialAggregateResult>();

    for (int i = 0; i < partitionCount; i++)
    {
        var subEngine = GrainFactory.GetGrain<ISubEngineGrain>(
            this.GetPrimaryKey(),
            keyExtension: i.ToString());

        partialResults.Add(await subEngine.GetPartialAggregate());
    }

    // Combine partial results (runs in coordinator grain)
    var finalResult = CombinePartialResults(partialResults);
    await PersistFinalResult(finalResult);
}
```

#### 4. Improved Governor with Dictionary

```csharp
// Modified: BatchProcessing.Grains/EngineGovernorGrain.cs
public class EngineGovernorGrain : Grain, IEngineGovernorGrain
{
    private readonly Dictionary<Guid, EngineGovernorStateRecord> _engines = new();
    private readonly Queue<Guid> _waitQueue = new(); // FIFO ordering

    public Task<TryStartResponse> TryStartEngine(EngineStatusRecord engineStatus)
    {
        var processId = engineStatus.ProcessId;

        // O(1) lookup
        if (!_engines.ContainsKey(processId))
        {
            _engines[processId] = new EngineGovernorStateRecord(
                engineStatus, DateTime.UtcNow, DateTime.UtcNow);
            _waitQueue.Enqueue(processId);
        }

        // Check capacity
        var inProgressCount = _engines.Values
            .Count(e => e.EngineStatus.Status == AnalysisStatusEnum.InProgress);

        if (inProgressCount >= _config.MaxActiveEngine)
        {
            return Task.FromResult(new TryStartResponse(false, "At capacity"));
        }

        // FIFO check - O(1)
        if (_waitQueue.Peek() != processId)
        {
            return Task.FromResult(new TryStartResponse(false, "Waiting in queue"));
        }

        // Approve and dequeue
        _waitQueue.Dequeue();
        _engines[processId].SetState(AnalysisStatusEnum.InProgress);

        return Task.FromResult(new TryStartResponse(true, null));
    }

    public Task UpdateStatus(EngineStatusRecord engineStatus)
    {
        if (_engines.TryGetValue(engineStatus.ProcessId, out var state))
        {
            if (engineStatus.Status == AnalysisStatusEnum.Completed)
            {
                _engines.Remove(engineStatus.ProcessId); // Cleanup!
            }
            else
            {
                state.SetState(engineStatus.Status);
            }
        }
        return Task.CompletedTask;
    }
}
```

### Configuration

```json
{
  "Engine": {
    "WorkerCount": 50,
    "MaxActiveEngine": 10,
    "PartitionSize": 100000,
    "BulkInsertBatchSize": 1000
  }
}
```

### Benefits

| Aspect | Improvement |
|--------|-------------|
| Memory | ~90% reduction (streaming vs upfront) |
| Throughput | ~5-10x (parallel partitions) |
| Scalability | Linear with silo count |
| Complexity | Moderate increase |

### Trade-offs

- More grains to manage (SubEngines)
- Partial aggregation logic needed
- Slightly more complex error handling

---

## Option B: Event-Sourced CQRS with Partitioned Processing

### Overview

Separate command (processing) and query (status) concerns using Orleans Event Sourcing. Commands are processed through partitioned grains, events are projected to read models, and the system becomes fully auditable with replay capability.

**Scale Target**: 1,000,000 - 10,000,000 records per batch

### Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Command Side (Write)                         │
└─────────────────────────────────────────────────────────────────┘
                                │
        ┌───────────────────────┼───────────────────────┐
        ▼                       ▼                       ▼
┌───────────────┐       ┌───────────────┐       ┌───────────────┐
│BatchCommandGrain│     │BatchCommandGrain│     │BatchCommandGrain│
│(JournaledGrain) │     │(JournaledGrain) │     │(JournaledGrain) │
│Partition 0      │     │Partition 1      │     │Partition N      │
│                 │     │                 │     │                 │
│Events:          │     │Events:          │     │Events:          │
│• RecordCreated  │     │• RecordCreated  │     │• RecordCreated  │
│• RecordProcessed│     │• RecordProcessed│     │• RecordProcessed│
│• PartitionDone  │     │• PartitionDone  │     │• PartitionDone  │
└───────────────┘       └───────────────┘       └───────────────┘
        │                       │                       │
        └───────────────────────┼───────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   Orleans Stream      │
                    │  "batch-events"       │
                    └───────────────────────┘
                                │
        ┌───────────────────────┼───────────────────────┐
        ▼                       ▼                       ▼
┌───────────────┐       ┌───────────────┐       ┌───────────────┐
│StatusProjector│       │AggregateProjector│    │AuditProjector │
│Grain          │       │Grain             │    │Grain          │
│               │       │                  │    │               │
│Updates:       │       │Updates:          │    │Updates:       │
│• Progress %   │       │• Running totals  │    │• Event log    │
│• Status       │       │• Averages        │    │• Timestamps   │
└───────────────┘       └───────────────┘       └───────────────┘
        │                       │                       │
        ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Query Side (Read)                           │
│                                                                  │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐           │
│  │Redis Cache  │   │MongoDB      │   │Event Store  │           │
│  │(Hot Status) │   │(Aggregates) │   │(Audit Log)  │           │
│  └─────────────┘   └─────────────┘   └─────────────┘           │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                    BatchQueryGrain                               │
│  [StatelessWorker] [ReadOnly]                                    │
│  • GetStatus() → Redis                                          │
│  • GetAggregates() → MongoDB                                    │
│  • GetAuditTrail() → Event Store                                │
└─────────────────────────────────────────────────────────────────┘
```

### Key Components

#### 1. Event Definitions

```csharp
// BatchProcessing.Abstractions/Events/BatchEvents.cs
[GenerateSerializer]
public abstract record BatchEvent
{
    [Id(0)] public Guid BatchId { get; init; }
    [Id(1)] public DateTime Timestamp { get; init; } = DateTime.UtcNow;
}

[GenerateSerializer]
public record BatchCreated(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] int TotalRecords,
    [property: Id(2)] int PartitionCount
) : BatchEvent;

[GenerateSerializer]
public record RecordProcessed(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] Guid RecordId,
    [property: Id(2)] int PartitionIndex,
    [property: Id(3)] RecordAnalysisResult Result
) : BatchEvent;

[GenerateSerializer]
public record PartitionCompleted(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] int PartitionIndex,
    [property: Id(2)] PartialAggregateResult PartialAggregate
) : BatchEvent;

[GenerateSerializer]
public record BatchCompleted(
    [property: Id(0)] Guid BatchId,
    [property: Id(1)] FinalAggregateResult FinalAggregate
) : BatchEvent;
```

#### 2. Journaled Command Grain

```csharp
// BatchProcessing.Grains/BatchCommandGrain.cs
public interface IBatchCommandGrain : IGrainWithGuidCompoundKey
{
    Task Initialize(int recordCount);
    Task ProcessNextBatch();
    Task<BatchPartitionState> GetState();
}

[GenerateSerializer]
public class BatchPartitionState
{
    [Id(0)] public int TotalRecords { get; set; }
    [Id(1)] public int ProcessedRecords { get; set; }
    [Id(2)] public AnalysisStatusEnum Status { get; set; }
    [Id(3)] public PartialAggregateResult PartialAggregate { get; set; }
}

public class BatchCommandGrain :
    JournaledGrain<BatchPartitionState, BatchEvent>,
    IBatchCommandGrain
{
    private IAsyncStream<BatchEvent> _eventStream;

    public override async Task OnActivateAsync(CancellationToken ct)
    {
        await base.OnActivateAsync(ct);

        // Get stream for publishing events
        var streamProvider = this.GetStreamProvider("BatchEvents");
        var batchId = this.GetPrimaryKey(out _);
        _eventStream = streamProvider.GetStream<BatchEvent>(
            StreamId.Create("batch-events", batchId));
    }

    public async Task Initialize(int recordCount)
    {
        RaiseEvent(new RecordsAssigned(
            this.GetPrimaryKey(out string partition),
            int.Parse(partition),
            recordCount));

        await ConfirmEvents();
    }

    public async Task ProcessNextBatch()
    {
        var batchId = this.GetPrimaryKey(out string partitionKey);
        var partition = int.Parse(partitionKey);

        // Fetch next batch of unprocessed records
        var records = await FetchNextBatch(50);

        foreach (var record in records)
        {
            // Process record
            var result = await ProcessRecord(record);

            // Raise event (persisted via event sourcing)
            RaiseEvent(new RecordProcessed(batchId, record.Id, partition, result));
        }

        // Confirm events are persisted
        await ConfirmEvents();

        // Publish to stream for projectors
        foreach (var evt in UnconfirmedEvents)
        {
            await _eventStream.OnNextAsync(evt);
        }
    }

    // Event handler - applies events to state
    protected override void TransitionState(
        BatchPartitionState state,
        BatchEvent @event)
    {
        switch (@event)
        {
            case RecordsAssigned e:
                state.TotalRecords = e.RecordCount;
                state.Status = AnalysisStatusEnum.NotStarted;
                break;

            case RecordProcessed e:
                state.ProcessedRecords++;
                UpdatePartialAggregate(state, e.Result);
                break;

            case PartitionCompleted e:
                state.Status = AnalysisStatusEnum.Completed;
                break;
        }
    }
}
```

#### 3. Event Projector Grains

```csharp
// BatchProcessing.Grains/Projectors/StatusProjectorGrain.cs
[ImplicitStreamSubscription("batch-events")]
public class StatusProjectorGrain : Grain, IStatusProjectorGrain, IAsyncObserver<BatchEvent>
{
    private readonly IDistributedCache _redis;

    public async Task OnNextAsync(BatchEvent evt, StreamSequenceToken token)
    {
        switch (evt)
        {
            case RecordProcessed e:
                // Increment processed count in Redis (atomic)
                await _redis.IncrementAsync($"batch:{e.BatchId}:processed");
                break;

            case BatchCompleted e:
                // Update final status
                await _redis.SetAsync($"batch:{e.BatchId}:status", "Completed");
                await _redis.SetAsync($"batch:{e.BatchId}:result",
                    JsonSerializer.Serialize(e.FinalAggregate));
                break;
        }
    }
}

// BatchProcessing.Grains/Projectors/AggregateProjectorGrain.cs
[ImplicitStreamSubscription("batch-events")]
public class AggregateProjectorGrain : Grain, IAggregateProjectorGrain, IAsyncObserver<BatchEvent>
{
    private readonly IMongoCollection<BatchAggregateDocument> _collection;

    public async Task OnNextAsync(BatchEvent evt, StreamSequenceToken token)
    {
        switch (evt)
        {
            case PartitionCompleted e:
                // Upsert partial aggregate to MongoDB
                await _collection.UpdateOneAsync(
                    filter: Builders<BatchAggregateDocument>.Filter.Eq(d => d.BatchId, e.BatchId),
                    update: Builders<BatchAggregateDocument>.Update
                        .Push(d => d.PartialAggregates, e.PartialAggregate)
                        .Set(d => d.LastUpdated, DateTime.UtcNow),
                    options: new UpdateOptions { IsUpsert = true });
                break;

            case BatchCompleted e:
                // Store final aggregate
                await _collection.UpdateOneAsync(
                    filter: Builders<BatchAggregateDocument>.Filter.Eq(d => d.BatchId, e.BatchId),
                    update: Builders<BatchAggregateDocument>.Update
                        .Set(d => d.FinalAggregate, e.FinalAggregate)
                        .Set(d => d.CompletedAt, DateTime.UtcNow));
                break;
        }
    }
}
```

#### 4. Read-Only Query Grain

```csharp
// BatchProcessing.Grains/BatchQueryGrain.cs
[StatelessWorker]
public class BatchQueryGrain : Grain, IBatchQueryGrain
{
    private readonly IDistributedCache _redis;
    private readonly IMongoCollection<BatchAggregateDocument> _mongoCollection;

    [ReadOnly]
    public async Task<BatchStatusRecord> GetStatus(Guid batchId)
    {
        // Fast read from Redis cache
        var processed = await _redis.GetAsync<int>($"batch:{batchId}:processed");
        var total = await _redis.GetAsync<int>($"batch:{batchId}:total");
        var status = await _redis.GetAsync<string>($"batch:{batchId}:status");

        return new BatchStatusRecord(batchId, status, processed, total);
    }

    [ReadOnly]
    public async Task<BatchAggregateResult> GetAggregates(Guid batchId)
    {
        // Read from MongoDB projection
        var doc = await _mongoCollection
            .Find(d => d.BatchId == batchId)
            .FirstOrDefaultAsync();

        return doc?.FinalAggregate;
    }
}
```

### Batch Coordinator with Transactions

```csharp
// BatchProcessing.Grains/BatchCoordinatorGrain.cs
public class BatchCoordinatorGrain : Grain, IBatchCoordinatorGrain
{
    public async Task<Guid> StartBatch(int totalRecords)
    {
        var batchId = this.GetPrimaryKey();
        var partitionSize = 100_000;
        var partitionCount = (int)Math.Ceiling(totalRecords / (double)partitionSize);

        // Initialize all partition grains
        var initTasks = new List<Task>();
        for (int i = 0; i < partitionCount; i++)
        {
            var partitionGrain = GrainFactory.GetGrain<IBatchCommandGrain>(
                batchId, keyExtension: i.ToString());

            var recordsInPartition = Math.Min(
                partitionSize,
                totalRecords - (i * partitionSize));

            initTasks.Add(partitionGrain.Initialize(recordsInPartition));
        }
        await Task.WhenAll(initTasks);

        // Start processing (fire and forget to stream)
        _ = ProcessAllPartitions(batchId, partitionCount);

        return batchId;
    }

    private async Task ProcessAllPartitions(Guid batchId, int partitionCount)
    {
        var processTasks = new List<Task>();

        for (int i = 0; i < partitionCount; i++)
        {
            var partitionGrain = GrainFactory.GetGrain<IBatchCommandGrain>(
                batchId, keyExtension: i.ToString());

            processTasks.Add(ProcessPartitionLoop(partitionGrain));
        }

        await Task.WhenAll(processTasks);

        // Collect and combine results
        await FinalizeResults(batchId, partitionCount);
    }
}
```

### Stream Configuration

```csharp
// Program.cs - Silo Configuration
siloBuilder.AddMemoryStreams("BatchEvents")
    .AddMemoryGrainStorage("PubSubStore");

// Or for persistence: Azure Event Hubs
siloBuilder.AddEventHubStreams("BatchEvents", configurator =>
{
    configurator.ConfigureEventHub(ob => ob.Configure(options =>
    {
        options.ConfigureEventHubConnection(
            connectionString,
            "batch-events",
            "$Default");
    }));
    configurator.UseAzureTableCheckpointer(ob => ob.Configure(options =>
    {
        options.ConfigureTableServiceClient(storageConnectionString);
    }));
});
```

### Benefits

| Aspect | Improvement |
|--------|-------------|
| Auditability | Complete event history, replay capability |
| Read Performance | Dedicated read models, cached in Redis |
| Write Performance | Append-only events, no contention |
| Recovery | Rebuild state from events |
| Scalability | Independent scaling of read/write |

### Trade-offs

- Significant complexity increase
- Eventual consistency for queries
- More infrastructure (Redis, Event Store)
- Event schema versioning required

---

## Option C: Fully Reactive Stream Processing Pipeline

### Overview

Replace the request-response grain model with a fully reactive, stream-based pipeline. Records flow through processing stages as streams, enabling true horizontal scaling with backpressure and exactly-once processing semantics.

**Scale Target**: 10,000,000+ records per batch

### Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      Ingestion Layer                             │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │              RecordGeneratorGrain (per batch)              │  │
│  │  • Streams records to "raw-records" topic                  │  │
│  │  • Backpressure-aware (pauses if consumers slow)           │  │
│  │  • Checkpoints progress for resume                         │  │
│  └───────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   Orleans Stream      │
                    │  "raw-records"        │
                    │  (Kafka/Event Hubs)   │
                    │  Partitioned by       │
                    │  RecordId % N         │
                    └───────────────────────┘
                                │
         ┌──────────────────────┼──────────────────────┐
         ▼                      ▼                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Processing Layer                              │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐           │
│  │Processor    │   │Processor    │   │Processor    │           │
│  │Partition 0  │   │Partition 1  │   │Partition N  │           │
│  │             │   │             │   │             │           │
│  │[Stateless]  │   │[Stateless]  │   │[Stateless]  │           │
│  │• Validates  │   │• Validates  │   │• Validates  │           │
│  │• Transforms │   │• Transforms │   │• Transforms │           │
│  │• Persists   │   │• Persists   │   │• Persists   │           │
│  └─────────────┘   └─────────────┘   └─────────────┘           │
└─────────────────────────────────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   Orleans Stream      │
                    │  "processed-records"  │
                    └───────────────────────┘
                                │
         ┌──────────────────────┼──────────────────────┐
         ▼                      ▼                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Aggregation Layer                              │
│  ┌─────────────────────────────────────────────────────────────┐│
│  │              AggregatorGrain (per batch)                    ││
│  │  • Receives processed events                                ││
│  │  • Maintains running aggregates in-memory                   ││
│  │  • Checkpoints to storage periodically                     ││
│  │  • Emits "batch-completed" when all records processed       ││
│  └─────────────────────────────────────────────────────────────┘│
│                                                                  │
│  ┌──────────────────┐  ┌──────────────────┐                    │
│  │WindowAggregator  │  │WindowAggregator  │ (Tumbling windows) │
│  │0-10K records     │  │10K-20K records   │                    │
│  └──────────────────┘  └──────────────────┘                    │
└─────────────────────────────────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   Orleans Stream      │
                    │  "aggregates"         │
                    └───────────────────────┘
                                │
┌─────────────────────────────────────────────────────────────────┐
│                    Sink Layer                                    │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐           │
│  │MongoDB Sink │   │Redis Sink   │   │Webhook Sink │           │
│  │             │   │             │   │             │           │
│  │Final results│   │Live status  │   │Notifications│           │
│  └─────────────┘   └─────────────┘   └─────────────┘           │
└─────────────────────────────────────────────────────────────────┘
```

### Key Components

#### 1. Stream-Based Record Generator

```csharp
// BatchProcessing.Grains/Streaming/RecordGeneratorGrain.cs
public interface IRecordGeneratorGrain : IGrainWithGuidKey
{
    Task StartGeneration(int totalRecords);
    Task PauseGeneration();
    Task ResumeGeneration();
    Task<GeneratorStatus> GetStatus();
}

public class RecordGeneratorGrain : Grain, IRecordGeneratorGrain
{
    private IAsyncStream<RecordBatch> _outputStream;
    private GeneratorState _state;
    private CancellationTokenSource _cts;
    private IDisposable _backpressureTimer;

    public override async Task OnActivateAsync(CancellationToken ct)
    {
        var streamProvider = this.GetStreamProvider("BatchProcessing");
        _outputStream = streamProvider.GetStream<RecordBatch>(
            StreamId.Create("raw-records", this.GetPrimaryKey()));

        // Load checkpoint if resuming
        _state = await LoadCheckpoint();
    }

    public async Task StartGeneration(int totalRecords)
    {
        _state.TotalRecords = totalRecords;
        _cts = new CancellationTokenSource();

        // Register for backpressure signals
        RegisterBackpressureHandler();

        await GenerateLoop(_cts.Token);
    }

    private async Task GenerateLoop(CancellationToken ct)
    {
        var batchSize = 1000;
        var faker = BogusService.CreateFaker(this.GetPrimaryKey());

        while (_state.GeneratedCount < _state.TotalRecords && !ct.IsCancellationRequested)
        {
            // Check backpressure
            if (_state.IsPaused)
            {
                await Task.Delay(100, ct);
                continue;
            }

            // Generate batch
            var count = Math.Min(batchSize, _state.TotalRecords - _state.GeneratedCount);
            var records = faker.Generate(count);

            // Send to stream
            await _outputStream.OnNextAsync(new RecordBatch
            {
                BatchId = this.GetPrimaryKey(),
                Records = records,
                SequenceNumber = _state.GeneratedCount
            });

            _state.GeneratedCount += count;

            // Checkpoint every 10K records
            if (_state.GeneratedCount % 10_000 == 0)
            {
                await SaveCheckpoint();
            }
        }

        // Signal completion
        await _outputStream.OnNextAsync(new RecordBatch
        {
            BatchId = this.GetPrimaryKey(),
            IsEndOfStream = true,
            TotalRecords = _state.TotalRecords
        });
    }
}
```

#### 2. Stateless Stream Processor

```csharp
// BatchProcessing.Grains/Streaming/RecordProcessorGrain.cs
[StatelessWorker(maxLocalWorkers: 20)]
[ImplicitStreamSubscription("raw-records")]
public class RecordProcessorGrain : Grain, IRecordProcessorGrain, IAsyncObserver<RecordBatch>
{
    private IAsyncStream<ProcessedRecordBatch> _outputStream;
    private readonly ContextFactory _contextFactory;
    private readonly SemaphoreSlim _dbSemaphore = new(10); // Limit DB connections

    public override async Task OnActivateAsync(CancellationToken ct)
    {
        var streamProvider = this.GetStreamProvider("BatchProcessing");

        // Subscribe to input stream (handled by ImplicitStreamSubscription)

        // Get output stream
        _outputStream = streamProvider.GetStream<ProcessedRecordBatch>(
            StreamId.Create("processed-records", Guid.Empty)); // Broadcast
    }

    public async Task OnNextAsync(RecordBatch batch, StreamSequenceToken token)
    {
        if (batch.IsEndOfStream)
        {
            // Forward end-of-stream marker
            await _outputStream.OnNextAsync(new ProcessedRecordBatch
            {
                BatchId = batch.BatchId,
                IsEndOfStream = true
            });
            return;
        }

        // Process records in parallel with bounded concurrency
        var processedRecords = new List<ProcessedRecord>();

        await Parallel.ForEachAsync(
            batch.Records,
            new ParallelOptions { MaxDegreeOfParallelism = 10 },
            async (record, ct) =>
            {
                await _dbSemaphore.WaitAsync(ct);
                try
                {
                    var result = await ProcessRecord(record);
                    lock (processedRecords)
                    {
                        processedRecords.Add(result);
                    }
                }
                finally
                {
                    _dbSemaphore.Release();
                }
            });

        // Emit processed batch
        await _outputStream.OnNextAsync(new ProcessedRecordBatch
        {
            BatchId = batch.BatchId,
            Records = processedRecords,
            SequenceNumber = batch.SequenceNumber
        });
    }

    private async Task<ProcessedRecord> ProcessRecord(BatchProcessItem record)
    {
        await using var context = _contextFactory.Create();

        // Simulate processing
        await Task.Delay(Random.Shared.Next(50, 150));

        // Compute analysis result
        var result = new BatchProcessItemAnalysisResult
        {
            Age = DateTime.Now.Year - record.Person.DateOfBirth.Year
        };

        // Persist
        record.Status = BatchProcessItemStatusEnum.Completed;
        record.AnalysisResult = result;
        await context.SaveChangesAsync();

        return new ProcessedRecord
        {
            RecordId = record.Id,
            Result = result
        };
    }
}
```

#### 3. Windowed Aggregator

```csharp
// BatchProcessing.Grains/Streaming/AggregatorGrain.cs
[ImplicitStreamSubscription("processed-records")]
public class AggregatorGrain : Grain, IAggregatorGrain, IAsyncObserver<ProcessedRecordBatch>
{
    private readonly Dictionary<Guid, BatchAggregationState> _batches = new();
    private IAsyncStream<BatchCompletedEvent> _outputStream;

    public async Task OnNextAsync(ProcessedRecordBatch batch, StreamSequenceToken token)
    {
        if (!_batches.TryGetValue(batch.BatchId, out var state))
        {
            state = new BatchAggregationState();
            _batches[batch.BatchId] = state;
        }

        if (batch.IsEndOfStream)
        {
            state.TotalExpected = batch.TotalRecords;
            await CheckCompletion(batch.BatchId, state);
            return;
        }

        // Update running aggregates
        foreach (var record in batch.Records)
        {
            state.ProcessedCount++;
            state.SumAge += record.Result.Age;
            state.SumDependents += record.Result.Dependents;
            state.SumHouseholdSize += record.Result.HouseholdSize;

            // Track marital status distribution
            state.MaritalStatusCounts.AddOrUpdate(
                record.Result.MaritalStatus,
                1,
                (_, count) => count + 1);
        }

        // Emit intermediate aggregate every 10K records
        if (state.ProcessedCount % 10_000 == 0)
        {
            await EmitIntermediateAggregate(batch.BatchId, state);
        }

        await CheckCompletion(batch.BatchId, state);
    }

    private async Task CheckCompletion(Guid batchId, BatchAggregationState state)
    {
        if (state.TotalExpected > 0 && state.ProcessedCount >= state.TotalExpected)
        {
            // Compute final aggregates
            var finalResult = new FinalAggregateResult
            {
                BatchId = batchId,
                AverageAge = state.SumAge / (double)state.ProcessedCount,
                AverageDependents = state.SumDependents / (double)state.ProcessedCount,
                AverageHouseholdSize = state.SumHouseholdSize / (double)state.ProcessedCount,
                MaritalStatusDistribution = state.MaritalStatusCounts.ToDictionary(
                    kvp => kvp.Key,
                    kvp => kvp.Value / (double)state.ProcessedCount)
            };

            // Emit completion event
            await _outputStream.OnNextAsync(new BatchCompletedEvent
            {
                BatchId = batchId,
                FinalAggregate = finalResult,
                CompletedAt = DateTime.UtcNow
            });

            // Cleanup
            _batches.Remove(batchId);
        }
    }
}
```

#### 4. Sink Grains

```csharp
// BatchProcessing.Grains/Streaming/Sinks/MongoDbSinkGrain.cs
[ImplicitStreamSubscription("aggregates")]
public class MongoDbSinkGrain : Grain, IAsyncObserver<BatchCompletedEvent>
{
    private readonly IMongoCollection<BatchResult> _collection;

    public async Task OnNextAsync(BatchCompletedEvent evt, StreamSequenceToken token)
    {
        await _collection.InsertOneAsync(new BatchResult
        {
            BatchId = evt.BatchId,
            FinalAggregate = evt.FinalAggregate,
            CompletedAt = evt.CompletedAt
        });
    }
}

// BatchProcessing.Grains/Streaming/Sinks/RedisSinkGrain.cs
[ImplicitStreamSubscription("processed-records")]
public class RedisSinkGrain : Grain, IAsyncObserver<ProcessedRecordBatch>
{
    private readonly IDistributedCache _redis;

    public async Task OnNextAsync(ProcessedRecordBatch batch, StreamSequenceToken token)
    {
        // Update live progress counter
        await _redis.IncrementAsync($"batch:{batch.BatchId}:processed", batch.Records.Count);

        if (batch.IsEndOfStream)
        {
            await _redis.SetAsync($"batch:{batch.BatchId}:status", "Completed");
        }
    }
}
```

### Stream Provider Configuration (Kafka)

```csharp
// Program.cs
siloBuilder.AddKafka("BatchProcessing")
    .WithOptions(options =>
    {
        options.BrokerList = new[] { "kafka:9092" };
        options.ConsumerGroupId = "orleans-batch-processor";
        options.ConsumeMode = ConsumeMode.LastCommittedMessage;
    })
    .AddTopicConfiguration("raw-records", config =>
    {
        config.NumberOfPartitions = 16;
        config.ReplicationFactor = 3;
    })
    .AddTopicConfiguration("processed-records", config =>
    {
        config.NumberOfPartitions = 8;
        config.ReplicationFactor = 3;
    })
    .WithCheckpointer<AzureTableCheckpointer>();
```

### Exactly-Once Processing with Outbox

```csharp
// BatchProcessing.Grains/Streaming/ExactlyOnceProcessorGrain.cs
public class ExactlyOnceProcessorGrain : Grain, IAsyncObserver<RecordBatch>
{
    private readonly ApplicationContext _context;

    public async Task OnNextAsync(RecordBatch batch, StreamSequenceToken token)
    {
        // Transactional outbox pattern
        await using var transaction = await _context.Database.BeginTransactionAsync();

        try
        {
            // Process records
            foreach (var record in batch.Records)
            {
                var processed = await ProcessRecord(record);

                // Write to outbox table (same transaction as business data)
                _context.Outbox.Add(new OutboxMessage
                {
                    Id = Guid.NewGuid(),
                    Topic = "processed-records",
                    Payload = JsonSerializer.Serialize(processed),
                    CreatedAt = DateTime.UtcNow
                });
            }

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

// Separate outbox publisher (runs in background)
public class OutboxPublisherService : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var messages = await _context.Outbox
                .Where(m => !m.Published)
                .OrderBy(m => m.CreatedAt)
                .Take(100)
                .ToListAsync(ct);

            foreach (var message in messages)
            {
                await _stream.OnNextAsync(
                    JsonSerializer.Deserialize<ProcessedRecordBatch>(message.Payload));

                message.Published = true;
                message.PublishedAt = DateTime.UtcNow;
            }

            await _context.SaveChangesAsync(ct);
            await Task.Delay(100, ct);
        }
    }
}
```

### Benefits

| Aspect | Improvement |
|--------|-------------|
| Throughput | 100K+ records/second |
| Scalability | Add partitions/silos dynamically |
| Backpressure | Built-in via stream providers |
| Recovery | Checkpoint-based resume |
| Exactly-Once | Outbox pattern support |

### Trade-offs

- Highest complexity
- Requires Kafka/Event Hubs infrastructure
- Eventual consistency model
- Complex debugging and monitoring
- Steeper learning curve

---

## Comparison Matrix

| Aspect | Current | Option A | Option B | Option C |
|--------|---------|----------|----------|----------|
| **Scale** | 50K | 1M | 10M | 100M+ |
| **Throughput** | 1K/s | 5-10K/s | 20-50K/s | 100K+/s |
| **Memory** | High | Low | Low | Minimal |
| **Complexity** | Low | Medium | High | Very High |
| **Latency** | Low | Low | Medium | Medium-High |
| **Recovery** | Manual | Partial | Full (events) | Full (checkpoints) |
| **Auditability** | None | Basic | Full | Full |
| **Infrastructure** | Orleans + MongoDB | Same | + Redis + Event Store | + Kafka |
| **Team Expertise** | Orleans basics | Orleans intermediate | Orleans + ES/CQRS | Orleans + Streaming |

---

## Recommendation

### For Your Current Use Case

**Start with Option A** (Hierarchical Fan-Out):
- Addresses immediate bottlenecks (memory, single coordinator)
- Moderate complexity increase
- 10-20x throughput improvement
- Same infrastructure (Orleans + MongoDB)
- Natural stepping stone to Option B/C

### Migration Path

```
Current → Option A → Option B → Option C
  │           │           │           │
  │           │           │           └─ 10M+ records, streaming use cases
  │           │           └─ 1M+ records, audit requirements
  │           └─ 100K-1M records, performance needs
  └─ < 50K records (current)
```

### Implementation Timeline

1. **Week 1-2**: Implement Option A core changes
   - Streaming record generation
   - SubEngine partitioning
   - Governor improvements

2. **Week 3-4**: Testing and optimization
   - Load testing at 500K records
   - Performance tuning
   - Documentation

3. **Future**: Evaluate Option B/C based on requirements
   - Event sourcing if audit trail needed
   - Full streaming if 10M+ scale required

---

## Appendix: Quick Reference

### Option A Key Files to Create/Modify

```
BatchProcessing.Grains/
├── Services/
│   └── BogusService.cs          # Add streaming generation
├── SubEngineGrain.cs            # NEW: Partition processor
├── EngineGrain.cs               # Modify: Coordinator logic
└── EngineGovernorGrain.cs       # Modify: Dictionary + cleanup

BatchProcessing.Abstractions/
└── Grains/
    └── ISubEngineGrain.cs       # NEW: Interface
```

### Option B Key Files to Create

```
BatchProcessing.Abstractions/
└── Events/
    └── BatchEvents.cs           # NEW: Event definitions

BatchProcessing.Grains/
├── BatchCommandGrain.cs         # NEW: JournaledGrain
├── BatchQueryGrain.cs           # NEW: Read model
└── Projectors/
    ├── StatusProjectorGrain.cs  # NEW: Redis projection
    └── AggregateProjectorGrain.cs # NEW: MongoDB projection
```

### Option C Key Files to Create

```
BatchProcessing.Grains/
└── Streaming/
    ├── RecordGeneratorGrain.cs  # NEW: Stream producer
    ├── RecordProcessorGrain.cs  # NEW: Stream processor
    ├── AggregatorGrain.cs       # NEW: Windowed aggregation
    └── Sinks/
        ├── MongoDbSinkGrain.cs  # NEW: Final results
        └── RedisSinkGrain.cs    # NEW: Live status
```

---

## References

- [Orleans Streaming Documentation](https://learn.microsoft.com/en-us/dotnet/orleans/streaming/)
- [Orleans Event Sourcing](https://learn.microsoft.com/en-us/dotnet/orleans/grains/event-sourcing/)
- [Orleans Design Patterns](https://github.com/OrleansContrib/DesignPatterns)
- [Microsoft Orleans Research Paper](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/Orleans-MSR-TR-2014-41.pdf)
- [Halo 4 Case Study](https://learn.microsoft.com/en-us/dotnet/orleans/overview)
