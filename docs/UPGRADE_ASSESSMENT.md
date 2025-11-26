# .NET Upgrade Feasibility Assessment

**Project:** Orleans Batch Processing on Aspire
**Current Version:** .NET 8.0
**Assessment Date:** November 2025
**Research Sources:** Microsoft docs, NuGet, GitHub releases, .NET Blog

---

## Executive Summary

This document assesses the feasibility of upgrading from .NET 8 to .NET 9 or .NET 10, including Orleans and Aspire framework upgrades.

**Recommendation:** Upgrade to **.NET 9 + Orleans 9.2.1 + Aspire 13** as the optimal balance of stability and modernization. .NET 10 compatibility with Orleans is unproven.

---

## Current Project State

### Target Framework
All projects target `net8.0`

### Package Versions

| Package | Current Version | Project(s) |
|---------|-----------------|------------|
| Microsoft.Orleans.Server | 8.1.0 | EngineServer |
| Microsoft.Orleans.Client | 8.1.0 | ApiService |
| Microsoft.Orleans.Sdk | 8.1.0 | Grains |
| Microsoft.Orleans.Clustering.Redis | 8.1.0 | EngineServer, ApiService |
| Aspire.Hosting.AppHost | 8.0.2 | AppHost |
| Aspire.Hosting.Orleans | 8.0.2 | AppHost |
| Aspire.Hosting.MongoDB | 8.0.2 | AppHost |
| Aspire.Hosting.Redis | 8.0.2 | AppHost |
| Aspire.StackExchange.Redis | 8.0.2 | EngineServer, ApiService |
| Aspire.MongoDB.Driver | 8.0.2 | Domain |
| OrleansDashboard | 8.0.0 | EngineServer |
| Microsoft.EntityFrameworkCore | 8.0.6 | Domain |
| MongoDB.EntityFrameworkCore | 8.0.3 | Domain |
| OpenTelemetry.* | 1.9.0 | ServiceDefaults |
| Microsoft.Extensions.Http.Resilience | 8.6.0 | ServiceDefaults |
| Microsoft.Extensions.ServiceDiscovery | 8.0.2 | ServiceDefaults |
| Bogus | 35.5.1 | Grains |

---

## Framework Release Status (November 2025)

### .NET Versions

| Version | Release Date | Support Type | End of Support |
|---------|--------------|--------------|----------------|
| .NET 8 | Nov 2023 | LTS | Nov 2026 |
| .NET 9 | Nov 2024 | STS | May 2026 |
| .NET 10 | Nov 11, 2025 | LTS | Nov 2028 |

### Orleans Versions

| Version | Release Date | Target Framework | Notes |
|---------|--------------|------------------|-------|
| Orleans 8.1.0 | Jan 2024 | net8.0 | Current |
| Orleans 9.0.0 | Nov 2024 | net8.0 | Major release |
| Orleans 9.2.1 | Jul 2025 | net8.0 | Latest stable |

**Critical Note:** Orleans 9.x explicitly targets `net8.0` - the team decided to keep the target framework at .NET 8 to make upgrades easier for users. It does NOT target net9.0 or net10.0 directly, but should run on them.

### Aspire Versions

| Version | Release Date | .NET Support | Notes |
|---------|--------------|--------------|-------|
| Aspire 8.0.2 | 2024 | .NET 8 | Current |
| Aspire 9.5 | Sep 2025 | .NET 8, 9, 10 RC1 | Pre-.NET 10 |
| Aspire 13 | Nov 11, 2025 | .NET 8, 9, 10 | Latest (with .NET 10) |

**Note:** Aspire jumped from 9.5 to 13 to align with .NET 10 and dropped the ".NET" prefix - now just "Aspire".

---

## Orleans 9 Breaking Changes

### High Impact for This Project

1. **Default Placement Strategy Changed**
   - `ResourceOptimizedPlacement` is now the default (was `RandomPlacement`)
   - Impact: May affect grain distribution behavior
   - Action: Test under load; optionally configure explicit strategy if needed

2. **Nullable Reference Types Enabled**
   - Orleans.Core.Abstractions now uses nullable reference types
   - Impact: Compilation warnings possible
   - Action: Review grain interfaces for nullable annotations

3. **Analyzer Severity Elevated**
   - ORLEANS0004 severity elevated to Error
   - Impact: Previous warnings may now fail build
   - Action: Fix any existing Orleans analyzer warnings before upgrading

### Medium Impact

4. **Adaptive Directory Caching Obsoleted**
   - Strategy has been deprecated and removed
   - Impact: None if not explicitly configured

5. **Increased Default Warning Times**
   - `RequestProcessingWarningTime` and `RequestQueueDelayWarningTime` have higher defaults
   - Impact: Fewer spurious warnings in logs

6. **Internal APIs Made Internal**
   - `AdoNetGrainDirectoryServiceCollectionExtensions` and `OrleansRelationalDownloadStream`
   - Impact: None (this project uses Redis/MongoDB, not ADO.NET)

### New Features Available

- Native `CancellationToken` support in grain methods
- Log-structured grain storage provider
- ADO.NET grain directory (if moving off Redis in future)
- Improved activation shedding
- Better cluster scalability

---

## Aspire 13 Changes

### Package Renames/Updates

| Old Package (8.x) | New Package (13.x) |
|-------------------|-------------------|
| Aspire.Hosting.AppHost | Aspire.Hosting.AppHost |
| Aspire.Hosting.Orleans | Aspire.Hosting.Orleans |
| Aspire.Hosting.MongoDB | Aspire.Hosting.MongoDB |
| Aspire.Hosting.Redis | Aspire.Hosting.Redis |
| Aspire.MongoDB.Driver | Aspire.MongoDB.Driver |
| Aspire.StackExchange.Redis | Aspire.StackExchange.Redis |

**Note:** Package names remain the same; version jumps to 13.0.0.

### Known Issues to Watch

- **MongoDB Driver Version Conflict** (fixed in 9.5+): Earlier Aspire 9.4.1 had conflicts between `Aspire.MongoDB.Driver` (requiring 2.x) and `Aspire.Hosting.MongoDB` (requiring 3.x). Aspire 13 uses MongoDB.Driver >= 3.5.0 consistently.

---

## OrleansDashboard Compatibility (RISK)

| Dashboard Version | Orleans Compatibility | Status |
|-------------------|----------------------|--------|
| OrleansDashboard 8.0.0 | Orleans 8.x | Current |
| OrleansDashboard 8.2.0 | Orleans 8.2.x | Latest available |

**RISK: No Orleans 9 compatible OrleansDashboard exists yet.**

Options:
1. **Test OrleansDashboard 8.2.0 with Orleans 9** - may work due to Orleans backward compatibility
2. **Remove OrleansDashboard temporarily** - use Aspire Dashboard + OpenTelemetry instead
3. **Wait for community update** - repo is actively maintained

**Note:** Orleans.Dashboard (Blazor-based) is NOT a viable alternative - abandoned since 2019, targets .NET Core 3.x.

---

## Upgrade Path Options

### Option A: Conservative (.NET 8 + Orleans 9 + Aspire 13)

**Stay on .NET 8, upgrade frameworks only**

| Component | From | To |
|-----------|------|-----|
| Target Framework | net8.0 | net8.0 (no change) |
| Orleans | 8.1.0 | 9.2.1 |
| Aspire | 8.0.2 | 13.0.0 |
| EF Core | 8.0.6 | 8.0.x (latest 8.x) |

**Pros:**
- Lowest risk
- Orleans 9.2.1 explicitly supports .NET 8 (early compatibility issues fixed)
- Aspire 13 supports .NET 8
- No TFM changes required

**Cons:**
- .NET 8 LTS ends Nov 2026 (one year away)
- Missing .NET 9/10 language and runtime improvements

**Risk Level:** Low

---

### Option B: Balanced (.NET 9 + Orleans 9 + Aspire 13) - RECOMMENDED

**Upgrade to .NET 9 with latest frameworks**

| Component | From | To |
|-----------|------|-----|
| Target Framework | net8.0 | net9.0 |
| Orleans | 8.1.0 | 9.2.1 |
| Aspire | 8.0.2 | 13.0.0 |
| EF Core | 8.0.6 | 9.0.x |
| OpenTelemetry | 1.9.0 | Latest |

**Pros:**
- Orleans 9 was designed for .NET 9 era
- Aspire 13 fully supports .NET 9
- Access to C# 13 features
- Performance improvements

**Cons:**
- .NET 9 is STS (support ends May 2026)
- Requires TFM changes in all projects
- Must plan for .NET 10 migration within 6 months

**Risk Level:** Low-Medium

---

### Option C: Aggressive (.NET 10 + Orleans 9 + Aspire 13)

**Upgrade to latest everything**

| Component | From | To |
|-----------|------|-----|
| Target Framework | net8.0 | net10.0 |
| Orleans | 8.1.0 | 9.2.1 |
| Aspire | 8.0.2 | 13.0.0 |
| EF Core | 8.0.6 | 10.0.x |
| OpenTelemetry | 1.9.0 | Latest |

**Pros:**
- LTS support until Nov 2028
- Latest C# 14 features
- Best long-term position
- All performance improvements

**Cons:**
- Orleans + .NET 10 combination is very new (weeks old)
- Limited community testing
- Potential undiscovered compatibility issues
- OrleansDashboard definitely not tested

**Risk Level:** Medium-High

---

## Recommendation

### Primary: Option B (.NET 9 + Orleans 9 + Aspire 13)

**Rationale:**
1. Orleans 9 was released during the .NET 9 cycle and is battle-tested with it
2. Aspire 13 explicitly supports .NET 9
3. Provides modernization benefits without bleeding-edge risk
4. Clear upgrade path to .NET 10 when Orleans community confirms compatibility

### Fallback: Option A (if issues arise)

If .NET 9 introduces unexpected issues, falling back to .NET 8 + Orleans 9 + Aspire 13 is straightforward since Orleans 9 explicitly targets net8.0.

---

## Detailed Upgrade Plan (Option B)

### Phase 1: Preparation

1. **Create upgrade branch**
2. **Verify build and tests pass** on current versions
3. **Document current behavior** for regression testing
4. **Check OrleansDashboard** compatibility or plan removal

### Phase 2: Framework Upgrades

1. **Update global.json** (if present) to .NET 9 SDK
2. **Update all .csproj files** - change `<TargetFramework>net8.0</TargetFramework>` to `net9.0`
3. **Update Orleans packages** to 9.2.1:
   - Microsoft.Orleans.Server
   - Microsoft.Orleans.Client
   - Microsoft.Orleans.Sdk
   - Microsoft.Orleans.Clustering.Redis

### Phase 3: Aspire Upgrades

1. **Update Aspire packages** to 13.0.0:
   - Aspire.Hosting.AppHost
   - Aspire.Hosting.Orleans
   - Aspire.Hosting.MongoDB
   - Aspire.Hosting.Redis
   - Aspire.StackExchange.Redis
   - Aspire.MongoDB.Driver

### Phase 4: Supporting Package Upgrades

1. **Update EF Core** to 9.0.x
2. **Update OpenTelemetry** packages to latest
3. **Update MongoDB.EntityFrameworkCore** to compatible version
4. **Update Microsoft.Extensions.*** packages

### Phase 5: OrleansDashboard Resolution

1. **Test OrleansDashboard 8.2.0** with Orleans 9
2. If incompatible:
   - Option A: Remove dashboard temporarily, rely on Aspire Dashboard + OpenTelemetry
   - Option B: Wait for 9.x compatible release from community

### Phase 6: Code Changes

1. **Address nullable reference warnings** in grain interfaces
2. **Review Orleans analyzer errors** (ORLEANS0004 now errors)
3. **Update any deprecated API calls**
4. **Test placement behavior** (new default: ResourceOptimizedPlacement)

### Phase 7: Testing

1. **Build verification** - all projects compile
2. **Startup test** - Aspire orchestration works
3. **Functional test** - batch processing end-to-end
4. **Load test** - verify grain placement behavior
5. **Dashboard test** - if retained

### Phase 8: Finalization

1. **Update CLAUDE.md** with new versions
2. **Update README** if needed
3. **Merge to main**

---

## Package Version Matrix (Target State)

### Option B Target Versions

| Package | Target Version |
|---------|----------------|
| Target Framework | net9.0 |
| Microsoft.Orleans.Server | 9.2.1 |
| Microsoft.Orleans.Client | 9.2.1 |
| Microsoft.Orleans.Sdk | 9.2.1 |
| Microsoft.Orleans.Clustering.Redis | 9.2.1 |
| Aspire.Hosting.AppHost | 13.0.0 |
| Aspire.Hosting.Orleans | 13.0.0 |
| Aspire.Hosting.MongoDB | 13.0.0 |
| Aspire.Hosting.Redis | 13.0.0 |
| Aspire.StackExchange.Redis | 13.0.0 |
| Aspire.MongoDB.Driver | 13.0.0 |
| OrleansDashboard | 8.2.0 (test) or remove |
| Microsoft.EntityFrameworkCore | 9.0.x |
| MongoDB.EntityFrameworkCore | 9.0.x (if available) |
| OpenTelemetry.* | 1.10.x |
| Microsoft.Extensions.Http.Resilience | 9.0.x |
| Microsoft.Extensions.ServiceDiscovery | 9.0.x |
| Bogus | 35.5.1 (no change needed) |

---

## Risk Summary

| Risk | Likelihood | Impact | Mitigation |
|------|------------|--------|------------|
| OrleansDashboard incompatibility | High | Medium | Remove or replace |
| Orleans analyzer build failures | Medium | Low | Fix warnings pre-upgrade |
| Placement behavior change | Low | Medium | Test under load |
| MongoDB driver conflicts | Low | High | Use aligned Aspire 13 packages |
| Unexpected runtime issues | Low | High | Thorough testing, fallback plan |

---

## Sources

- [.NET 10 Release Announcement - InfoQ](https://www.infoq.com/news/2025/11/dotnet-10-release/)
- [Orleans GitHub Releases](https://github.com/dotnet/orleans/releases)
- [Microsoft.Orleans.Core 9.2.1 - NuGet](https://www.nuget.org/packages/Microsoft.Orleans.Core)
- [Aspire 13 Release - Visual Studio Magazine](https://visualstudiomagazine.com/articles/2025/11/12/microsoft-releases-aspire-13.aspx)
- [What's new in Aspire 9.5 - Microsoft Learn](https://learn.microsoft.com/en-us/dotnet/aspire/whats-new/dotnet-aspire-9.5)
- [Orleans .NET 8 Compatibility Issue #9238](https://github.com/dotnet/orleans/issues/9238)
- [Aspire.Hosting.Orleans - NuGet](https://www.nuget.org/packages/Aspire.Hosting.Orleans/)
- [OrleansDashboard - NuGet](https://www.nuget.org/packages/OrleansDashboard/)
- [.NET Support Policy](https://dotnet.microsoft.com/en-us/platform/support/policy/dotnet-core)
- [Aspire Support Policy](https://dotnet.microsoft.com/en-us/platform/support/policy/aspire)
