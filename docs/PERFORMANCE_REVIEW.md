# Batch Engine Simulator Performance Review

> **Status**: Analysis Complete
> **Date**: 2025-11-26
> **Target**: .NET 9, Orleans 9.2.1, MongoDB.EntityFrameworkCore 9.0.3

---

## Executive Summary

This document provides a comprehensive performance analysis of the Orleans-based batch processing simulator, focusing on memory management, garbage collection optimization, database efficiency, and Orleans-specific patterns. The analysis identifies **15 critical issues** and provides prioritized, actionable recommendations.

### Impact Summary

| Category | Issues Found | Estimated Impact |
|----------|-------------|------------------|
| Memory Leaks | 2 | Critical |
| GC Pressure | 5 | High |
| Database Inefficiency | 4 | High |
| Suboptimal Patterns | 4 | Medium |

---

## Table of Contents

1. [Critical Issues](#1-critical-issues)
2. [Memory Management](#2-memory-management)
3. [Garbage Collection Optimization](#3-garbage-collection-optimization)
4. [Database & I/O Performance](#4-database--io-performance)
5. [Orleans-Specific Optimizations](#5-orleans-specific-optimizations)
6. [.NET 9 Performance Features](#6-net-9-performance-features)
7. [Recommendations Summary](#7-recommendations-summary)
8. [Implementation Priority](#8-implementation-priority)

---

## 1. Critical Issues

### 1.1 Memory Leak: Governor Queue Never Cleaned

**File:** `BatchProcessing.Grains/EngineGovernorGrain.cs:19`

**Problem:** The `_queue` list accumulates `EngineGovernorStateRecord` entries for every engine that starts, but entries are **never removed** when engines complete. This causes unbounded memory growth.

```csharp
// Current: No cleanup when engine completes
private readonly List<EngineGovernorStateRecord> _queue = new();

public Task UpdateStatus(EngineStatusRecord engineStatus)
{
    var state = _queue.FirstOrDefault(e => e.EngineStatus.ProcessId == engineStatus.ProcessId);
    if (state is not null)
    {
        state.SetState(engineStatus.Status);  // Updates but never removes
    }
    return Task.CompletedTask;
}
```

**Impact:** Memory grows linearly with batch process count. After 1000 batch processes, ~50KB+ retained unnecessarily.

**Fix:**
```csharp
public Task UpdateStatus(EngineStatusRecord engineStatus)
{
    var state = _queue.FirstOrDefault(e => e.EngineStatus.ProcessId == engineStatus.ProcessId);
    if (state is not null)
    {
        if (engineStatus.Status == AnalysisStatusEnum.Completed)
        {
            _queue.Remove(state);  // Clean up completed engines
        }
        else
        {
            state.SetState(engineStatus.Status);
        }
    }
    return Task.CompletedTask;
}
```

---

### 1.2 Massive Memory Spike: Upfront Record Generation

**File:** `BatchProcessing.Grains/Services/BogusService.cs:28`

**Problem:** `BogusService.Generate()` creates ALL records in memory before any persistence occurs.

```csharp
// Current: Allocates all records upfront
public static List<BatchProcessItem> Generate(Guid batchId, int numberOfRecords)
{
    return new Faker<BatchProcessItem>()
        // ... configuration
        .Generate(numberOfRecords);  // Creates ALL records in memory
}
```

**Impact:** For 100,000 records with embedded Person/Address objects:
- ~200 bytes per BatchProcessItem
- ~150 bytes per Person
- ~100 bytes per Address
- **Total: ~45MB memory spike** before first record is persisted

**Fix:** Use `IAsyncEnumerable` for streaming generation:
```csharp
public static async IAsyncEnumerable<BatchProcessItem[]> GenerateBatches(
    Guid batchId,
    int numberOfRecords,
    int batchSize = 100)
{
    var faker = new Faker<BatchProcessItem>()
        // ... configuration
        ;

    int remaining = numberOfRecords;
    while (remaining > 0)
    {
        int count = Math.Min(batchSize, remaining);
        yield return faker.Generate(count).ToArray();
        remaining -= count;
    }
}
```

---

### 1.3 N+1 Query Problem

**File:** `BatchProcessing.Grains/BatchProcessManagerGrain.cs:19-39`

**Problem:** `GetBatchProcesses()` executes 1 + N database queries where N = number of batch processes.

```csharp
// Current: N+1 queries
public async Task<List<BatchProcessRecord>> GetBatchProcesses()
{
    await using var context = contextFactory.Create();

    // Query 1: Get all processes
    var processes = await context.BatchProcesses
        .Select(bp => new { bp.Id, bp.CreatedOn, bp.CompletedOn, bp.Status })
        .ToListAsync();

    List<BatchProcessRecord> results = new List<BatchProcessRecord>();

    foreach (var process in processes)
    {
        // Query 2..N+1: Count items for EACH process
        var itemCount = await context.BatchProcessItems
            .CountAsync(bpi => bpi.BatchProcessId == process.Id);

        results.Add(new BatchProcessRecord(...));
    }
    return results;
}
```

**Impact:** With 100 batch processes, this executes **101 database queries**. At ~5ms per query, that's 500ms+ response time.

**Fix:** Use aggregation in a single query:
```csharp
public async Task<List<BatchProcessRecord>> GetBatchProcesses()
{
    await using var context = contextFactory.Create();

    // Single query with LEFT JOIN and GROUP BY
    var results = await context.BatchProcesses
        .GroupJoin(
            context.BatchProcessItems,
            bp => bp.Id,
            bpi => bpi.BatchProcessId,
            (bp, items) => new BatchProcessRecord(
                bp.Id,
                bp.CreatedOn,
                bp.CompletedOn,
                bp.Status,
                items.Count(),
                null
            ))
        .ToListAsync();

    return results;
}
```

---

### 1.4 In-Memory Aggregation Instead of Database

**File:** `BatchProcessing.Grains/EngineGrain.cs:269-310`

**Problem:** `GenerateAggregateResult()` loads ALL batch items into memory to compute averages, instead of letting the database perform the aggregation.

```csharp
// Current: Loads all records into memory
var records = await context.BatchProcessItems
    .Select(item => new
    {
        item.BatchProcessId,
        Age = DateTime.Now.Year - item.Person.DateOfBirth.Year,
        item.Person.HouseholdSize,
        item.Person.NumberOfDependents,
        item.Person.MaritalStatus
    })
    .Where(i => i.BatchProcessId == batchProcess.Id)
    .ToListAsync();  // Materializes ALL records

// Then performs grouping in-memory
var results = records
    .GroupBy(i => i.BatchProcessId)
    .Select(...)
```

**Impact:** For a batch with 100,000 items:
- Creates 100,000 anonymous type instances (~40 bytes each)
- **~4MB memory allocation** for temporary objects
- All become garbage immediately after aggregation

**Fix:** Push aggregation to database:
```csharp
// For MongoDB, use raw aggregation pipeline
var collection = _mongoDatabase.GetCollection<BatchProcessItem>("BatchProcessItem");

var pipeline = new BsonDocument[]
{
    new("$match", new BsonDocument("BatchProcessId", batchProcess.Id)),
    new("$group", new BsonDocument
    {
        { "_id", "$BatchProcessId" },
        { "avgAge", new BsonDocument("$avg",
            new BsonDocument("$subtract", new BsonArray { DateTime.Now.Year, new BsonDocument("$year", "$Person.DateOfBirth") })) },
        { "avgDependents", new BsonDocument("$avg", "$Person.NumberOfDependents") },
        { "avgHouseholdSize", new BsonDocument("$avg", "$Person.HouseholdSize") }
    })
};

var result = await collection.Aggregate<BsonDocument>(pipeline).FirstOrDefaultAsync();
```

---

## 2. Memory Management

### 2.1 Missing DbContext Disposal

**File:** `BatchProcessing.Grains/EngineGrain.cs:225`

**Problem:** `GetRecordCount()` creates a DbContext without `using` or `await using`.

```csharp
// Current: Context not disposed
private async Task<int> GetRecordCount()
{
    var processId = this.GetPrimaryKey();
    var context = contextFactory.Create();  // No disposal!

    return await context.BatchProcessItems.CountAsync(bpi => bpi.BatchProcessId == processId);
}
```

**Impact:** DbContext holds connections and internal caches. Without disposal, connections may not be returned to the pool promptly.

**Fix:**
```csharp
private async Task<int> GetRecordCount()
{
    var processId = this.GetPrimaryKey();
    await using var context = contextFactory.Create();

    return await context.BatchProcessItems.CountAsync(bpi => bpi.BatchProcessId == processId);
}
```

---

### 2.2 List Allocations Without Pre-sizing

**File:** `BatchProcessing.Grains/EngineGrain.cs:74, 112`

**Problem:** Lists are created without initial capacity, causing multiple array reallocations as they grow.

```csharp
// Current: No capacity specified
List<Task> tasks = new();  // Line 74
var workerTasks = new List<Task>();  // Line 112
```

**Fix:**
```csharp
// Pre-size based on expected count
List<Task> tasks = new(batches.Count());  // Or calculate from recordsToSimulate / batchSize
var workerTasks = new List<Task>(_workerCount);
```

---

### 2.3 Repeated EngineStatusRecord Allocations

**Files:** `BatchProcessing.Grains/EngineGrain.cs:97, 121, 157, 184`

**Problem:** Creates new `EngineStatusRecord` on every status update and check.

```csharp
// Called frequently in the processing loop
await governor.UpdateStatus(new EngineStatusRecord(
    this.GetPrimaryKey(), _status, _recordCount, _recordsProcessed, _createdOn));
```

**Impact:** Minor but cumulative. Each record is ~40 bytes, created multiple times per batch iteration.

**Fix:** Cache and reuse the record, updating only changed fields:
```csharp
private EngineStatusRecord _statusRecord;

public override Task OnActivateAsync(CancellationToken cancellationToken)
{
    _statusRecord = new EngineStatusRecord(
        this.GetPrimaryKey(), _status, _recordCount, _recordsProcessed, _createdOn);
    return base.OnActivateAsync(cancellationToken);
}

// Update in place (requires making EngineStatusRecord a class or using a mutable wrapper)
```

---

### 2.4 Inefficient Governor Lookups

**File:** `BatchProcessing.Grains/EngineGovernorGrain.cs:33, 70-84`

**Problem:** Uses `List<T>` with linear searches (O(n)) for lookups that happen on every request.

```csharp
// O(n) lookup on every TryStartEngine call
if (_queue.All(e => e.EngineStatus.ProcessId != engineStatus.ProcessId))

// O(n) lookup on every UpdateStatus call
var state = _queue.FirstOrDefault(e => e.EngineStatus.ProcessId == engineStatus.ProcessId);

// O(n) lookup to find first queued engine
var firstQueuedEngine = _queue
    .Where(e => e.EngineStatus.Status == AnalysisStatusEnum.NotStarted)
    .MinBy(e => e.CreatedOn);
```

**Fix:** Use `Dictionary<Guid, EngineGovernorStateRecord>` for O(1) lookups:
```csharp
private readonly Dictionary<Guid, EngineGovernorStateRecord> _engines = new();

// O(1) existence check
if (!_engines.ContainsKey(engineStatus.ProcessId))

// O(1) lookup
if (_engines.TryGetValue(engineStatus.ProcessId, out var state))

// For FIFO ordering, maintain a separate Queue<Guid> or use SortedDictionary
```

---

## 3. Garbage Collection Optimization

### 3.1 Enable Server GC

**File:** `Directory.Build.props` (add to existing)

**Problem:** Server GC is not explicitly enabled. For multi-processor servers running Orleans silos, Server GC provides better throughput.

**Fix:** Add to `Directory.Build.props`:
```xml
<Project>
  <PropertyGroup>
    <TargetFramework>net9.0</TargetFramework>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <LangVersion>latest</LangVersion>

    <!-- GC Optimization for Orleans Silos -->
    <ServerGarbageCollection>true</ServerGarbageCollection>
    <ConcurrentGarbageCollection>true</ConcurrentGarbageCollection>
  </PropertyGroup>
</Project>
```

**Impact:** Server GC is optimized for throughput on multi-core systems. Combined with .NET 9's DATAS (Dynamic Adaptation to Application Sizes), this provides:
- 8-12% less memory overhead
- Better handling of bursty workloads
- Reduced GC pause times

---

### 3.2 Configure Grain Activation Collection

**Problem:** Default grain activation timeout is too generous (2 hours in some configurations). Completed engines remain in memory longer than necessary.

**Fix:** Configure activation collection in `appsettings.json`:
```json
{
  "Orleans": {
    "GrainCollectionOptions": {
      "CollectionAge": "00:02:00",
      "DeactivationTimeout": "00:00:30"
    }
  }
}
```

Or configure per-grain type using attributes:
```csharp
[CollectionAgeLimit(Minutes = 2)]
internal class EngineGrain : Grain, IEngineGrain
```

---

### 3.3 Use ArrayPool for Batch Operations

**File:** `BatchProcessing.Grains/EngineGrain.cs`

**Problem:** Frequent array allocations during batch processing create GC pressure.

**Fix:** Use `ArrayPool<T>` for temporary arrays:
```csharp
using System.Buffers;

private async Task<List<AnalysisRecord>> GetBatch(int workerCount)
{
    await using var context = contextFactory.Create();

    // Rent array from pool
    var buffer = ArrayPool<Guid>.Shared.Rent(workerCount);
    try
    {
        var batch = await context.BatchProcessItems
            .Where(bpi => bpi.BatchProcessId == this.GetPrimaryKey()
                       && bpi.Status == BatchProcessItemStatusEnum.Created)
            .Select(bpi => bpi.Id)
            .Take(workerCount)
            .ToListAsync();

        return batch.Select(id => new AnalysisRecord(id)).ToList();
    }
    finally
    {
        ArrayPool<Guid>.Shared.Return(buffer);
    }
}
```

---

## 4. Database & I/O Performance

### 4.1 Add MongoDB Indexes

**Problem:** No explicit indexes defined for common query patterns.

**Fix:** Add indexes for frequently queried fields:
```csharp
// In ApplicationContext.OnModelCreating or via MongoDB shell
protected override void OnModelCreating(ModelBuilder modelBuilder)
{
    modelBuilder.Entity<BatchProcess>().ToCollection(nameof(BatchProcess));
    modelBuilder.Entity<BatchProcessItem>().ToCollection(nameof(BatchProcessItem));

    // Index for batch item queries
    modelBuilder.Entity<BatchProcessItem>()
        .HasIndex(bpi => new { bpi.BatchProcessId, bpi.Status });
}
```

Or via MongoDB shell:
```javascript
db.BatchProcessItem.createIndex({ "BatchProcessId": 1, "Status": 1 })
db.BatchProcess.createIndex({ "Status": 1, "CreatedOn": -1 })
```

---

### 4.2 Optimize Bulk Insert Batch Size

**File:** `BatchProcessing.Grains/EngineGrain.cs:71`

**Problem:** Fixed batch size of 100 may not be optimal for MongoDB.

```csharp
var batchSize = 100;  // Hardcoded
```

**Recommendation:** MongoDB typically performs well with batch sizes of 1000-5000 documents for InsertMany. Consider:
```csharp
var batchSize = config.Value.BulkInsertBatchSize;  // Make configurable, default 1000
```

---

### 4.3 Use Async Streaming for Large Results

**Problem:** `ToListAsync()` materializes entire result sets into memory.

**Fix:** For large result sets, use `IAsyncEnumerable`:
```csharp
// Instead of ToListAsync() for processing
await foreach (var item in context.BatchProcessItems
    .Where(bpi => bpi.BatchProcessId == processId)
    .AsAsyncEnumerable())
{
    // Process item without loading all into memory
}
```

---

## 5. Orleans-Specific Optimizations

### 5.1 Add [ReadOnly] Attribute to Read Methods

**Files:** Multiple grain files

**Problem:** Read-only methods don't have the `[ReadOnly]` attribute, preventing Orleans from optimizing concurrent reads.

**Fix:**
```csharp
// EngineGrain.cs - already has [ReadOnly] on GetStatus() - good!
[ReadOnly]
public Task<EngineStatusRecord> GetStatus() { ... }

// EngineGovernorGrain.cs - add [ReadOnly] to GetStatus
[ReadOnly]
public Task<EngineStatusRecord?> GetStatus(Guid processId) { ... }

// BatchProcessManagerGrain.cs - add [ReadOnly] to read methods
[ReadOnly]
public async Task<List<BatchProcessRecord>> GetBatchProcesses() { ... }

[ReadOnly]
public async Task<BatchProcessRecord?> GetBatchProcess(Guid id) { ... }
```

**Impact:** Allows Orleans to execute read-only methods concurrently, improving throughput for status queries.

---

### 5.2 Consider [Reentrant] for Governor Grain

**File:** `BatchProcessing.Grains/EngineGovernorGrain.cs`

**Problem:** Governor grain handles many concurrent requests but processes them sequentially.

**Consideration:** If `TryStartEngine` and `UpdateStatus` operations are carefully designed to be safe with interleaving, consider:
```csharp
[Reentrant]
public class EngineGovernorGrain : Grain, IEngineGovernorGrain
```

**Caution:** Only apply if state mutations are atomic and safe. The current implementation modifies `_queue` which requires careful analysis.

---

### 5.3 Use OneWay for Fire-and-Forget Updates

**File:** `BatchProcessing.Abstractions/Grains/IEngineGovernorGrain.cs`

**Problem:** `UpdateStatus` returns `Task` but the caller doesn't need to wait for completion.

**Fix:**
```csharp
public interface IEngineGovernorGrain : IGrainWithIntegerKey
{
    // ... other methods

    [OneWay]
    Task UpdateStatus(EngineStatusRecord engineStatus);
}
```

**Impact:** Reduces round-trip latency for status updates. The engine can continue processing immediately without waiting for the governor's acknowledgment.

---

### 5.4 Optimize Worker Grain Lifecycle

**File:** `BatchProcessing.Grains/EngineWorkerGrain.cs`

**Current:** Workers call `DeactivateOnIdle()` after each work item. This is good but could be optimized further.

**Consideration:** For high-throughput scenarios, let Orleans manage deactivation naturally:
```csharp
// Remove explicit deactivation if workers are reused frequently
// Orleans' StatelessWorker pooling handles this efficiently

// If keeping DeactivateOnIdle, ensure it's only called on success
public override async Task DoWork(Guid id)
{
    try
    {
        // ... work
    }
    finally
    {
        // Only deactivate if work completed (not on exception)
        if (/* success condition */)
        {
            DeactivateOnIdle();
        }
    }
}
```

---

## 6. .NET 9 Performance Features

### 6.1 Leverage DATAS (Enabled by Default)

.NET 9's Dynamic Adaptation to Application Sizes is now enabled by default, providing:
- Dynamic heap size adjustment based on long-lived data
- 8-12% memory overhead reduction
- Better handling of bursty batch processing workloads

**No action needed** - just ensure you're on .NET 9.

---

### 6.2 Use Collection Expressions

**Example optimization:**
```csharp
// Before
List<Task> tasks = new List<Task>();

// After (.NET 9 / C# 13)
List<Task> tasks = [];
```

---

### 6.3 Consider Frozen Collections for Static Data

If `BogusService` has any static lookup data, consider `FrozenDictionary` or `FrozenSet`:
```csharp
private static readonly FrozenSet<string> MaritalStatuses =
    new[] { "Single", "Married", "Divorced", "Widowed" }.ToFrozenSet();
```

---

### 6.4 EF Core 9 Query Improvements

EF Core 9 automatically provides:
- Table and projection pruning (removes unnecessary JOINs)
- Up to 30% faster query compilation
- Improved batching of SQL commands

**Ensure queries use proper projections** to benefit from automatic optimizations.

---

## 7. Recommendations Summary

### Critical (Fix Immediately)

| # | Issue | File | Impact |
|---|-------|------|--------|
| 1 | Governor queue memory leak | `EngineGovernorGrain.cs:19` | Memory grows unbounded |
| 2 | Upfront record generation | `BogusService.cs:28` | 45MB+ memory spike |
| 3 | N+1 query problem | `BatchProcessManagerGrain.cs:19-39` | 100x database queries |
| 4 | In-memory aggregation | `EngineGrain.cs:269-310` | 4MB+ temp allocations |

### High Priority

| # | Issue | File | Impact |
|---|-------|------|--------|
| 5 | Missing DbContext disposal | `EngineGrain.cs:225` | Connection pool exhaustion |
| 6 | No Server GC | `Directory.Build.props` | Suboptimal GC performance |
| 7 | Linear queue searches | `EngineGovernorGrain.cs` | O(n) per request |
| 8 | Missing MongoDB indexes | `ApplicationContext.cs` | Slow queries |

### Medium Priority

| # | Issue | File | Impact |
|---|-------|------|--------|
| 9 | List pre-sizing | `EngineGrain.cs:74,112` | Minor GC pressure |
| 10 | Missing [ReadOnly] | Multiple grains | Reduced concurrency |
| 11 | Repeated record allocations | `EngineGrain.cs` | Minor GC pressure |
| 12 | Fixed batch size | `EngineGrain.cs:71` | Suboptimal bulk inserts |

### Low Priority (Nice to Have)

| # | Issue | File | Impact |
|---|-------|------|--------|
| 13 | [OneWay] for UpdateStatus | `IEngineGovernorGrain.cs` | Minor latency |
| 14 | ArrayPool usage | `EngineGrain.cs` | Minor GC pressure |
| 15 | Collection expressions | Various | Code clarity |

---

## 8. Implementation Priority

### Phase 1: Critical Fixes (Immediate)
1. Fix Governor queue memory leak
2. Implement streaming record generation
3. Fix N+1 query problem
4. Move aggregation to database

### Phase 2: High Priority (Next Sprint)
5. Fix DbContext disposal
6. Enable Server GC
7. Replace List with Dictionary in Governor
8. Add MongoDB indexes

### Phase 3: Optimization (Backlog)
9-15. Remaining optimizations

---

## Appendix A: Benchmarking Recommendations

Before and after implementing fixes, measure:

```csharp
// Memory metrics
GC.GetTotalMemory(forceFullCollection: true)
GC.CollectionCount(generation: 0|1|2)

// Timing
Stopwatch.StartNew()

// Orleans metrics (via dashboard)
- Grain activation count
- Message throughput
- Silo memory usage
```

---

## Appendix B: References

- [Orleans Best Practices](https://learn.microsoft.com/en-us/dotnet/orleans/resources/best-practices)
- [.NET 9 Performance Improvements](https://devblogs.microsoft.com/dotnet/performance-improvements-in-net-9/)
- [EF Core 9 Performance](https://learn.microsoft.com/en-us/ef/core/what-is-new/ef-core-9.0/whatsnew)
- [MongoDB .NET Driver Best Practices](https://www.mongodb.com/docs/drivers/csharp/current/fundamentals/serialization/)
- [ArrayPool Performance](https://adamsitnik.com/Array-Pool/)
