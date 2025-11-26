# .NET 9 Upgrade Plan

> **Status**: COMPLETE
> **Branch**: `upgrade/net9-orleans9-aspire13`
> **Approach**: Batch upgrade with Directory.Build.props centralization

---

## Progress Tracker

| Phase | Status | Notes |
|-------|--------|-------|
| 1. Setup | ✅ COMPLETE | Branch created. Baseline skipped - .NET 10 SDK deprecates Aspire workload |
| 2. Infrastructure | ✅ COMPLETE | Directory.Build.props created |
| 3. TFM + Packages | ✅ COMPLETE | All 12 csproj files updated |
| 4. Build Verification | ✅ COMPLETE | Fixed ORLEANS0004 + Aspire SDK. Build succeeded |
| 5. Dashboard Test | ✅ COMPLETE | OrleansDashboard 8.2.0 builds with Orleans 9.2.1 |
| 6. Runtime Test | ✅ COMPLETE | User verified runtime |
| 7. Finalize | ✅ COMPLETE | Commit e1cca2d |

**Legend**: ⬜ NOT STARTED | 🔄 IN PROGRESS | ✅ COMPLETE | ❌ BLOCKED

---

## Phase 1: Setup

### 1.1 Create upgrade branch
```bash
git checkout -b upgrade/net9-orleans9-aspire13
```
- [ ] Branch created

### 1.2 Verify baseline builds
```bash
dotnet clean BatchProcessing.sln
dotnet build BatchProcessing.sln
```
- [ ] Build succeeds with zero errors
- [ ] Note any warnings for later comparison

### 1.3 Document current state
- [ ] Run `dotnet run --project BatchProcessing.AppHost` and verify it starts
- [ ] Confirm all services appear in Aspire Dashboard

---

## Phase 2: Infrastructure - Create Directory.Build.props

### 2.1 Create centralized build properties

Create file: `Directory.Build.props` in solution root

```xml
<Project>
  <PropertyGroup>
    <TargetFramework>net9.0</TargetFramework>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <LangVersion>latest</LangVersion>
  </PropertyGroup>
</Project>
```

- [ ] File created

### 2.2 Simplify all csproj files

Remove from each csproj (these will be inherited from Directory.Build.props):
- `<TargetFramework>net8.0</TargetFramework>`
- `<ImplicitUsings>enable</ImplicitUsings>`
- `<Nullable>enable</Nullable>`

**Files to modify (12 total):**
- [ ] `BatchProcessing.Abstractions/BatchProcessing.Abstractions.csproj`
- [ ] `BatchProcessing.ApiService/BatchProcessing.ApiService.csproj`
- [ ] `BatchProcessing.AppHost/BatchProcessing.AppHost.csproj`
- [ ] `BatchProcessing.Common/BatchProcessing.Common.csproj`
- [ ] `BatchProcessing.Dashboard/BatchProcessing.Dashboard.csproj`
- [ ] `BatchProcessing.Domain/BatchProcessing.Domain.csproj`
- [ ] `BatchProcessing.EngineServer/BatchProcessing.EngineServer.csproj`
- [ ] `BatchProcessing.Grains/BatchProcessing.Grains.csproj`
- [ ] `BatchProcessing.ServiceDefaults/BatchProcessing.ServiceDefaults.csproj`
- [ ] `BatchProcessing.Shared/BatchProcessing.Shared.csproj`
- [ ] `BatchProcessing.Web/BatchProcessing.Web.csproj`
- [ ] `OrleansEngine/OrleansEngine.csproj`

---

## Phase 3: Package Upgrades (Batch)

### 3.1 Version Target Matrix

| Package | From | To |
|---------|------|-----|
| **Orleans** | | |
| Microsoft.Orleans.Server | 8.1.0 | 9.2.1 |
| Microsoft.Orleans.Client | 8.1.0 | 9.2.1 |
| Microsoft.Orleans.Sdk | 8.1.0 | 9.2.1 |
| Microsoft.Orleans.Clustering.Redis | 8.1.0 | 9.2.1 |
| Microsoft.Orleans.Persistence.Redis | 8.1.0 | 9.2.1 |
| OrleansDashboard | 8.0.0 | 8.2.0 |
| **Aspire** | | |
| Aspire.Hosting.AppHost | 8.0.2 | 9.2.0 |
| Aspire.Hosting.Orleans | 8.0.2 | 9.2.0 |
| Aspire.Hosting.MongoDB | 8.0.2 | 9.2.0 |
| Aspire.Hosting.Redis | 8.0.2 | 9.2.0 |
| Aspire.StackExchange.Redis | 8.0.2 | 9.2.0 |
| Aspire.MongoDB.Driver | 8.0.2 | 9.2.0 |
| **EF Core / Data** | | |
| Microsoft.EntityFrameworkCore | 8.0.6 | 9.0.0 |
| MongoDB.EntityFrameworkCore | 8.0.3 | 8.2.3 (or latest) |
| **OpenTelemetry** | | |
| OpenTelemetry.Exporter.OpenTelemetryProtocol | 1.9.0 | 1.10.0 |
| OpenTelemetry.Extensions.Hosting | 1.9.0 | 1.10.0 |
| OpenTelemetry.Instrumentation.AspNetCore | 1.9.0 | 1.10.0 |
| OpenTelemetry.Instrumentation.Http | 1.9.0 | 1.10.0 |
| OpenTelemetry.Instrumentation.Runtime | 1.9.0 | 1.10.0 |
| **Extensions** | | |
| Microsoft.Extensions.Http.Resilience | 8.6.0 | 9.0.0 |
| Microsoft.Extensions.ServiceDiscovery | 8.0.2 | 9.0.0 |
| Microsoft.Extensions.Hosting | 8.0.0 | 9.0.0 |

### 3.2 Update packages by project

**BatchProcessing.Abstractions/BatchProcessing.Abstractions.csproj**
- [ ] `Microsoft.Orleans.Sdk` → 9.2.1

**BatchProcessing.ApiService/BatchProcessing.ApiService.csproj**
- [ ] `Aspire.StackExchange.Redis` → 9.2.0
- [ ] `Microsoft.Orleans.Client` → 9.2.1
- [ ] `Microsoft.Orleans.Clustering.Redis` → 9.2.1

**BatchProcessing.AppHost/BatchProcessing.AppHost.csproj**
- [ ] `Aspire.Hosting.AppHost` → 9.2.0
- [ ] `Aspire.Hosting.MongoDB` → 9.2.0
- [ ] `Aspire.Hosting.Orleans` → 9.2.0
- [ ] `Aspire.Hosting.Redis` → 9.2.0

**BatchProcessing.Dashboard/BatchProcessing.Dashboard.csproj**
- [ ] `Microsoft.Orleans.Server` → 9.2.1
- [ ] `Microsoft.Orleans.Clustering.Redis` → 9.2.1
- [ ] `OrleansDashboard` → 8.2.0
- [ ] `Aspire.StackExchange.Redis` → 9.2.0

**BatchProcessing.Domain/BatchProcessing.Domain.csproj**
- [ ] `Microsoft.EntityFrameworkCore` → 9.0.0
- [ ] `Aspire.MongoDB.Driver` → 9.2.0
- [ ] `MongoDB.EntityFrameworkCore` → 8.2.3 (check latest)

**BatchProcessing.EngineServer/BatchProcessing.EngineServer.csproj**
- [ ] `Microsoft.Orleans.Server` → 9.2.1
- [ ] `Aspire.StackExchange.Redis` → 9.2.0
- [ ] `OrleansDashboard` → 8.2.0
- [ ] `Microsoft.Orleans.Clustering.Redis` → 9.2.1

**BatchProcessing.Grains/BatchProcessing.Grains.csproj**
- [ ] `Microsoft.Orleans.Sdk` → 9.2.1

**BatchProcessing.ServiceDefaults/BatchProcessing.ServiceDefaults.csproj**
- [ ] `Microsoft.Extensions.Http.Resilience` → 9.0.0
- [ ] `Microsoft.Extensions.ServiceDiscovery` → 9.0.0
- [ ] `OpenTelemetry.Exporter.OpenTelemetryProtocol` → 1.10.0
- [ ] `OpenTelemetry.Extensions.Hosting` → 1.10.0
- [ ] `OpenTelemetry.Instrumentation.AspNetCore` → 1.10.0
- [ ] `OpenTelemetry.Instrumentation.Http` → 1.10.0
- [ ] `OpenTelemetry.Instrumentation.Runtime` → 1.10.0

**OrleansEngine/OrleansEngine.csproj**
- [ ] `Aspire.StackExchange.Redis` → 9.2.0
- [ ] `Microsoft.Extensions.Hosting` → 9.0.0
- [ ] `Microsoft.Orleans.Server` → 9.2.1
- [ ] `Microsoft.Orleans.Sdk` → 9.2.1
- [ ] `Microsoft.Orleans.Clustering.Redis` → 9.2.1
- [ ] `Microsoft.Orleans.Persistence.Redis` → 9.2.1

---

## Phase 4: Build Verification

### 4.1 Restore and build
```bash
dotnet restore BatchProcessing.sln
dotnet build BatchProcessing.sln
```

- [ ] NuGet restore succeeds
- [ ] Build succeeds

### 4.2 Fix compilation errors (if any)

**Potential issues to watch for:**

1. **ORLEANS0004 analyzer errors** - Orleans 9 elevates this to error
   - Fix: Address any grain serialization issues

2. **Nullable reference warnings** - Orleans 9 enables nullable on abstractions
   - Files to check: `BatchProcessing.Abstractions/Grains/*.cs`
   - Fix: Add appropriate nullable annotations

3. **MongoDB.EntityFrameworkCore compatibility**
   - If 8.2.3 doesn't work with EF Core 9, try latest version or stay on 8.x

- [ ] All compilation errors resolved
- [ ] Note any suppressions added

---

## Phase 5: OrleansDashboard Compatibility Test

### 5.1 Test OrleansDashboard 8.2.0 with Orleans 9.2.1

```bash
dotnet run --project BatchProcessing.AppHost
```

- [ ] Application starts without dashboard-related exceptions

**If dashboard works:**
- [ ] Navigate to dashboard endpoint and verify UI loads
- [ ] Dashboard test: PASSED

**If dashboard fails (runtime exception):**

Execute fallback - remove OrleansDashboard:

1. Remove package references:
   - [ ] `BatchProcessing.Dashboard/BatchProcessing.Dashboard.csproj` - remove OrleansDashboard
   - [ ] `BatchProcessing.EngineServer/BatchProcessing.EngineServer.csproj` - remove OrleansDashboard

2. Comment out dashboard code:
   - [ ] `BatchProcessing.EngineServer/Program.cs` lines 19-21 (UseDashboard) and line 26
   - [ ] `BatchProcessing.Dashboard/Program.cs` lines 12, 20

3. Rebuild and verify:
   ```bash
   dotnet build BatchProcessing.sln
   ```
   - [ ] Build succeeds without dashboard

---

## Phase 6: Runtime Verification

### 6.1 Start Aspire orchestration
```bash
cd BatchProcessing.AppHost && dotnet run
```

- [ ] All services start (check Aspire Dashboard)
- [ ] Redis container running
- [ ] MongoDB container running
- [ ] Orleans cluster forms (3 EngineServer replicas)

### 6.2 Functional test

1. Open Blazor Web UI at the Engine page
2. Create a batch processing run with 100 records
3. Monitor progress

- [ ] Batch processing starts
- [ ] Workers process records
- [ ] Batch completes successfully
- [ ] Results persisted to MongoDB

### 6.3 Orleans behavior verification

- [ ] Grain activation works across silos
- [ ] Governor throttling functions correctly
- [ ] No unexpected errors in logs

**Note:** Default placement strategy changed from `RandomPlacement` to `ResourceOptimizedPlacement`. Monitor for any unexpected grain distribution behavior.

---

## Phase 7: Finalize

### 7.1 Commit changes
```bash
git add -A
git commit -m "Upgrade to .NET 9, Orleans 9.2.1, Aspire 9.2.0

- Target framework: net8.0 → net9.0
- Orleans: 8.1.0 → 9.2.1
- Aspire: 8.0.2 → 9.2.0
- EF Core: 8.0.6 → 9.0.0
- OpenTelemetry: 1.9.0 → 1.10.0
- Added Directory.Build.props for centralized versioning
- OrleansDashboard: [STATUS FROM PHASE 5]

🤖 Generated with Claude Code"
```

- [ ] Commit created

### 7.2 Update documentation

- [ ] Update `CLAUDE.md` with new versions
- [ ] Update `docs/UPGRADE_ASSESSMENT.md` to mark as complete

### 7.3 Final verification on clean clone (optional)
```bash
cd /tmp && git clone --branch upgrade/net9-orleans9-aspire13 . test-clone
cd test-clone && dotnet build && dotnet run --project BatchProcessing.AppHost
```

- [ ] Clean build works

### 7.4 Merge to main
```bash
git checkout main
git merge upgrade/net9-orleans9-aspire13
git push
```

- [ ] Merged to main

---

## Rollback Procedure

If critical issues arise at any phase:

```bash
# Discard all changes and return to main
git checkout main
git branch -D upgrade/net9-orleans9-aspire13
```

Or to rollback to a specific phase commit:
```bash
git log --oneline  # find commit hash
git reset --hard <commit-hash>
```

---

## Files Modified Summary

| File | Changes |
|------|---------|
| `Directory.Build.props` | **NEW** - Centralized TFM and build properties |
| `BatchProcessing.Abstractions/BatchProcessing.Abstractions.csproj` | Remove TFM/props, update Orleans.Sdk |
| `BatchProcessing.ApiService/BatchProcessing.ApiService.csproj` | Remove TFM/props, update Orleans + Aspire |
| `BatchProcessing.AppHost/BatchProcessing.AppHost.csproj` | Remove TFM/props, update Aspire.Hosting.* |
| `BatchProcessing.Common/BatchProcessing.Common.csproj` | Remove TFM/props only |
| `BatchProcessing.Dashboard/BatchProcessing.Dashboard.csproj` | Remove TFM/props, update Orleans + Dashboard |
| `BatchProcessing.Domain/BatchProcessing.Domain.csproj` | Remove TFM/props, update EF Core + MongoDB |
| `BatchProcessing.EngineServer/BatchProcessing.EngineServer.csproj` | Remove TFM/props, update Orleans + Dashboard |
| `BatchProcessing.Grains/BatchProcessing.Grains.csproj` | Remove TFM/props, update Orleans.Sdk |
| `BatchProcessing.ServiceDefaults/BatchProcessing.ServiceDefaults.csproj` | Remove TFM/props, update OTEL + Extensions |
| `BatchProcessing.Shared/BatchProcessing.Shared.csproj` | Remove TFM/props only |
| `BatchProcessing.Web/BatchProcessing.Web.csproj` | Remove TFM/props only |
| `OrleansEngine/OrleansEngine.csproj` | Remove TFM/props, update Orleans + Aspire |
| `BatchProcessing.EngineServer/Program.cs` | Maybe: comment dashboard code |
| `BatchProcessing.Dashboard/Program.cs` | Maybe: comment dashboard code |
| `CLAUDE.md` | Update version references |

---

## Known Risks

| Risk | Likelihood | Mitigation |
|------|------------|------------|
| OrleansDashboard 8.2.0 incompatible | Medium | Remove dashboard, use Aspire Dashboard |
| MongoDB.EntityFrameworkCore version | Low | Try multiple versions, or stay on 8.x EF Core for Domain only |
| Orleans placement behavior change | Low | Monitor, add explicit `[RandomPlacement]` if needed |
| ORLEANS0004 build errors | Low | Already checked - no warnings in current code |

---

## Resume Instructions

To continue this upgrade from any point:

1. Read this plan file (`docs/NET9_UPGRADE_PLAN.md`) to identify current phase status
2. Look at the checkbox states to see what's completed
3. Continue from the first unchecked item
4. Update checkboxes and status as you progress
5. If blocked, update the Notes column in the Progress Tracker
