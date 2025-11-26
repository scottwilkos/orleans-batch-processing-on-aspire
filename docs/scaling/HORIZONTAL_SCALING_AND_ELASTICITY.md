# Horizontal Scaling & Elastic Autoscaling

> **Purpose**: Detailed guide for scaling Orleans batch processing from idle to maximum throughput
> **Target**: Azure Kubernetes Service (AKS), Azure Container Apps, and generic Kubernetes
> **Key Feature**: Zero-to-scale elasticity with cost optimization

---

## Table of Contents

1. [Scaling Philosophy](#scaling-philosophy)
2. [Theoretical Throughput Limits](#theoretical-throughput-limits)
3. [Elastic Scaling Architecture](#elastic-scaling-architecture)
4. [Azure Kubernetes Service (AKS) Configuration](#azure-kubernetes-service-aks-configuration)
5. [Azure Container Apps Configuration](#azure-container-apps-configuration)
6. [Generic Kubernetes Configuration](#generic-kubernetes-configuration)
7. [Orleans Cluster Elasticity](#orleans-cluster-elasticity)
8. [Database Scaling Strategies](#database-scaling-strategies)
9. [Message Broker Scaling](#message-broker-scaling)
10. [Cost Optimization](#cost-optimization)
11. [Monitoring & Alerts](#monitoring--alerts)
12. [Implementation Patterns](#implementation-patterns)

---

## Scaling Philosophy

### The Three States

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          ELASTIC SCALING STATES                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐              │
│  │    IDLE      │      │   WARMING    │      │    ACTIVE    │              │
│  │              │      │              │      │              │              │
│  │  1-2 silos   │─────>│  3-10 silos  │─────>│  10-200 silos│              │
│  │  Min cost    │      │  Scaling up  │      │  Max throughput              │
│  │  Health only │      │  Queue drain │      │  Full capacity│              │
│  └──────────────┘      └──────────────┘      └──────────────┘              │
│         ^                                            │                      │
│         │                                            │                      │
│         └────────────────────────────────────────────┘                      │
│                      Scale down (cooldown)                                  │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Core Principles

1. **Pay for what you use**: Idle state should cost minimal infrastructure
2. **Scale ahead of demand**: Predictive scaling when batches are submitted
3. **Graceful degradation**: Backpressure over failure
4. **Fast scale-up, slow scale-down**: Prevent thrashing

---

## Theoretical Throughput Limits

### Option A: Inline Processing - Maximum Scale

| Silos | Workers/Silo | Total Workers | Records/sec | Scenarios/sec | 40K Batch |
|-------|--------------|---------------|-------------|---------------|-----------|
| 2 | 50 | 100 | ~200 | ~1,400 | 3-4 min |
| 5 | 100 | 500 | ~1,000 | ~7,000 | 40 sec |
| 10 | 100 | 1,000 | ~2,000 | ~14,000 | 20 sec |
| 25 | 100 | 2,500 | ~5,000 | ~35,000 | 8 sec |
| 50 | 100 | 5,000 | ~10,000 | ~70,000 | 4 sec |
| 100 | 100 | 10,000 | ~20,000 | ~140,000 | 2 sec |
| 200 | 100 | 20,000 | ~40,000 | ~280,000 | 1 sec |

**Theoretical Maximum**: ~50,000 records/sec (~350,000 scenarios/sec)

**Limiting Factors at Scale**:
- Orleans membership protocol overhead beyond 200 silos
- MongoDB write throughput (requires sharding)
- Network bandwidth between silos
- CPU-bound scenario execution time

### Option B: Fan-Out Workers - Maximum Scale

| Silos | Workers/Silo | Total Workers | Scenarios/sec | Records/sec | 40K Batch |
|-------|--------------|---------------|---------------|-------------|-----------|
| 3 | 100 | 300 | ~3,000 | ~430 | 1.5 min |
| 6 | 150 | 900 | ~9,000 | ~1,300 | 30 sec |
| 12 | 200 | 2,400 | ~24,000 | ~3,400 | 12 sec |
| 25 | 200 | 5,000 | ~50,000 | ~7,100 | 6 sec |
| 50 | 200 | 10,000 | ~100,000 | ~14,300 | 3 sec |
| 100 | 200 | 20,000 | ~200,000 | ~28,600 | 1.5 sec |
| 200 | 200 | 40,000 | ~400,000 | ~57,100 | <1 sec |

**Theoretical Maximum**: ~500,000 scenarios/sec (~70,000 records/sec)

**Limiting Factors at Scale**:
- Aggregator grain hot-spotting (1 per record)
- Cross-silo grain communication
- Memory for active aggregator grains
- MongoDB bulk write throughput

### Option C: Streaming Pipeline - Maximum Scale

| Partitions | Silos | Consumers | Events/sec | Records/sec | 40K Batch |
|------------|-------|-----------|------------|-------------|-----------|
| 8 | 4 | 8 | ~50,000 | ~7,100 | 6 sec |
| 16 | 8 | 16 | ~100,000 | ~14,300 | 3 sec |
| 32 | 16 | 32 | ~200,000 | ~28,600 | 1.5 sec |
| 64 | 32 | 64 | ~400,000 | ~57,100 | <1 sec |
| 128 | 64 | 128 | ~800,000 | ~114,300 | <0.5 sec |
| 256 | 128 | 256 | ~1,500,000 | ~214,300 | <0.3 sec |

**Theoretical Maximum**: ~2,000,000+ events/sec (~300,000 records/sec)

**Limiting Factors at Scale**:
- Kafka partition count (practical ~1000)
- Consumer rebalancing overhead
- Cosmos DB/MongoDB write throughput
- Network egress costs

### Comparison Summary

| Metric | Option A | Option B | Option C |
|--------|----------|----------|----------|
| **Max Records/sec** | ~50,000 | ~70,000 | ~300,000 |
| **Max Scenarios/sec** | ~350,000 | ~500,000 | ~2,100,000 |
| **Idle Cost/Month** | ~$50 | ~$75 | ~$200 |
| **Max Scale Cost/Month** | ~$50,000 | ~$75,000 | ~$150,000 |
| **Scale-up Time** | 30-60 sec | 30-60 sec | 10-30 sec |
| **Complexity** | Low | Medium | High |

---

## Elastic Scaling Architecture

### System Overview

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                           ELASTIC BATCH PROCESSING SYSTEM                            │
├─────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                      │
│  ┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐               │
│  │   API Gateway   │     │  Batch Queue    │     │  Scale Manager  │               │
│  │   (Always On)   │────>│  (Azure Queue/  │────>│  (Watches Queue)│               │
│  │                 │     │   Service Bus)  │     │                 │               │
│  └─────────────────┘     └─────────────────┘     └────────┬────────┘               │
│                                                           │                         │
│                                                           │ Triggers                │
│                                                           ▼                         │
│  ┌──────────────────────────────────────────────────────────────────────────────┐  │
│  │                         KUBERNETES CLUSTER                                    │  │
│  │  ┌─────────────────────────────────────────────────────────────────────────┐ │  │
│  │  │                    ORLEANS SILO DEPLOYMENT                              │ │  │
│  │  │                                                                         │ │  │
│  │  │  IDLE STATE (min replicas = 2)                                         │ │  │
│  │  │  ┌─────────┐  ┌─────────┐                                              │ │  │
│  │  │  │ Silo 1  │  │ Silo 2  │                                              │ │  │
│  │  │  │ Primary │  │ Standby │                                              │ │  │
│  │  │  └─────────┘  └─────────┘                                              │ │  │
│  │  │                                                                         │ │  │
│  │  │  ACTIVE STATE (scaled up based on queue depth)                         │ │  │
│  │  │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐      │ │  │
│  │  │  │ Silo 1  │  │ Silo 2  │  │ Silo 3  │  │ Silo 4  │  │ Silo N  │      │ │  │
│  │  │  └─────────┘  └─────────┘  └─────────┘  └─────────┘  └─────────┘      │ │  │
│  │  │                                                                         │ │  │
│  │  └─────────────────────────────────────────────────────────────────────────┘ │  │
│  │                                                                               │  │
│  │  ┌─────────────────────────────────────────────────────────────────────────┐ │  │
│  │  │              HORIZONTAL POD AUTOSCALER (HPA) / KEDA                     │ │  │
│  │  │                                                                         │ │  │
│  │  │  Metrics:                                                               │ │  │
│  │  │  - Queue depth (primary)                                                │ │  │
│  │  │  - CPU utilization (secondary)                                          │ │  │
│  │  │  - Custom Orleans metrics                                               │ │  │
│  │  └─────────────────────────────────────────────────────────────────────────┘ │  │
│  └──────────────────────────────────────────────────────────────────────────────┘  │
│                                                                                      │
│  ┌──────────────────────────────────────────────────────────────────────────────┐  │
│  │                           DATA TIER (Auto-scaling)                            │  │
│  │                                                                               │  │
│  │  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐              │  │
│  │  │    MongoDB      │  │     Redis       │  │  Event Hubs/    │              │  │
│  │  │    Atlas        │  │    (Optional)   │  │  Kafka          │              │  │
│  │  │  (Auto-scale)   │  │                 │  │  (Option C)     │              │  │
│  │  └─────────────────┘  └─────────────────┘  └─────────────────┘              │  │
│  └──────────────────────────────────────────────────────────────────────────────┘  │
│                                                                                      │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

### Scale Decision Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         SCALE DECISION ALGORITHM                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  START                                                                       │
│    │                                                                         │
│    ▼                                                                         │
│  ┌─────────────────────┐                                                    │
│  │ Read Current State  │                                                    │
│  │ - Queue depth       │                                                    │
│  │ - Active batches    │                                                    │
│  │ - Current replicas  │                                                    │
│  │ - CPU/Memory        │                                                    │
│  └──────────┬──────────┘                                                    │
│             │                                                                │
│             ▼                                                                │
│  ┌─────────────────────┐     YES    ┌─────────────────────┐                │
│  │ Queue depth = 0 AND │──────────> │ Scale to MIN        │                │
│  │ No active batches?  │            │ (2 replicas)        │                │
│  └──────────┬──────────┘            │ Cooldown: 10 min    │                │
│             │ NO                     └─────────────────────┘                │
│             ▼                                                                │
│  ┌─────────────────────┐                                                    │
│  │ Calculate target:   │                                                    │
│  │                     │                                                    │
│  │ records_pending =   │                                                    │
│  │   queue_depth *     │                                                    │
│  │   avg_batch_size    │                                                    │
│  │                     │                                                    │
│  │ target_replicas =   │                                                    │
│  │   ceil(records /    │                                                    │
│  │   records_per_silo) │                                                    │
│  │                     │                                                    │
│  │ Clamp to [MIN, MAX] │                                                    │
│  └──────────┬──────────┘                                                    │
│             │                                                                │
│             ▼                                                                │
│  ┌─────────────────────┐     YES    ┌─────────────────────┐                │
│  │ target > current?   │──────────> │ Scale UP immediately│                │
│  │                     │            │ (no cooldown)       │                │
│  └──────────┬──────────┘            └─────────────────────┘                │
│             │ NO                                                             │
│             ▼                                                                │
│  ┌─────────────────────┐     YES    ┌─────────────────────┐                │
│  │ target < current    │──────────> │ Scale DOWN          │                │
│  │ AND cooldown passed?│            │ (gradual, 1 at time)│                │
│  └──────────┬──────────┘            └─────────────────────┘                │
│             │ NO                                                             │
│             ▼                                                                │
│  ┌─────────────────────┐                                                    │
│  │ Maintain current    │                                                    │
│  │ replica count       │                                                    │
│  └─────────────────────┘                                                    │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Azure Kubernetes Service (AKS) Configuration

### Cluster Setup

```yaml
# aks-cluster.yaml
apiVersion: containerservice.azure.com/v1
kind: ManagedCluster
metadata:
  name: orleans-batch-cluster
spec:
  location: eastus2
  kubernetesVersion: "1.29"

  # System node pool (always on, small)
  agentPoolProfiles:
    - name: system
      count: 2
      vmSize: Standard_D2s_v5
      mode: System
      osDiskSizeGB: 128

    # Worker node pool (auto-scaling)
    - name: workers
      minCount: 0
      maxCount: 100
      vmSize: Standard_D4s_v5  # 4 vCPU, 16GB RAM
      mode: User
      enableAutoScaling: true
      osDiskSizeGB: 256
      nodeLabels:
        workload: orleans-silo
      nodeTaints:
        - key: workload
          value: orleans
          effect: NoSchedule

    # High-memory pool for aggregation (Option B/C)
    - name: aggregators
      minCount: 0
      maxCount: 20
      vmSize: Standard_E4s_v5  # 4 vCPU, 32GB RAM
      mode: User
      enableAutoScaling: true
      nodeLabels:
        workload: orleans-aggregator

  # Enable cluster autoscaler
  autoScalerProfile:
    scaleDownDelayAfterAdd: "10m"
    scaleDownUnneededTime: "10m"
    scaleDownUtilizationThreshold: "0.5"
    maxGracefulTerminationSec: "600"
```

### Orleans Silo Deployment

```yaml
# orleans-silo-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: orleans-silo
  namespace: batch-processing
spec:
  replicas: 2  # Minimum for HA
  selector:
    matchLabels:
      app: orleans-silo
  template:
    metadata:
      labels:
        app: orleans-silo
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
    spec:
      terminationGracePeriodSeconds: 120  # Allow grain deactivation

      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              podAffinityTerm:
                labelSelector:
                  matchLabels:
                    app: orleans-silo
                topologyKey: kubernetes.io/hostname

      tolerations:
        - key: workload
          value: orleans
          effect: NoSchedule

      nodeSelector:
        workload: orleans-silo

      containers:
        - name: silo
          image: myregistry.azurecr.io/batch-processor:latest

          ports:
            - name: silo
              containerPort: 11111
            - name: gateway
              containerPort: 30000
            - name: http
              containerPort: 8080

          env:
            - name: ORLEANS_CLUSTER_ID
              value: "batch-cluster"
            - name: ORLEANS_SERVICE_ID
              value: "batch-processor"
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: POD_IP
              valueFrom:
                fieldRef:
                  fieldPath: status.podIP

          resources:
            requests:
              cpu: "2"
              memory: "4Gi"
            limits:
              cpu: "4"
              memory: "8Gi"

          livenessProbe:
            httpGet:
              path: /health/live
              port: 8080
            initialDelaySeconds: 30
            periodSeconds: 10

          readinessProbe:
            httpGet:
              path: /health/ready
              port: 8080
            initialDelaySeconds: 10
            periodSeconds: 5

          lifecycle:
            preStop:
              exec:
                command:
                  - /bin/sh
                  - -c
                  - |
                    # Graceful shutdown: stop accepting work, drain existing
                    curl -X POST http://localhost:8080/admin/drain
                    sleep 60
```

### KEDA ScaledObject (Queue-Based Scaling)

```yaml
# keda-scaledobject.yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: orleans-silo-scaler
  namespace: batch-processing
spec:
  scaleTargetRef:
    name: orleans-silo
  pollingInterval: 15
  cooldownPeriod: 300  # 5 min cooldown before scale-down
  minReplicaCount: 2   # Always keep 2 for HA
  maxReplicaCount: 100

  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleUp:
          stabilizationWindowSeconds: 0  # Scale up immediately
          policies:
            - type: Percent
              value: 100
              periodSeconds: 15
            - type: Pods
              value: 10
              periodSeconds: 15
          selectPolicy: Max
        scaleDown:
          stabilizationWindowSeconds: 300  # Wait 5 min
          policies:
            - type: Percent
              value: 10
              periodSeconds: 60
          selectPolicy: Min

  triggers:
    # Primary: Azure Service Bus queue depth
    - type: azure-servicebus
      metadata:
        queueName: batch-requests
        namespace: batch-processing-sb
        messageCount: "1000"  # 1 replica per 1000 messages
      authenticationRef:
        name: azure-servicebus-auth

    # Secondary: CPU utilization
    - type: cpu
      metricType: Utilization
      metadata:
        value: "70"

    # Tertiary: Custom Orleans metrics
    - type: prometheus
      metadata:
        serverAddress: http://prometheus:9090
        metricName: orleans_grain_activations
        query: sum(orleans_grain_activations{grain_type="RecordWorker"})
        threshold: "5000"  # Scale when >5000 active workers
```

### Service Bus Auth for KEDA

```yaml
# keda-auth.yaml
apiVersion: keda.sh/v1alpha1
kind: TriggerAuthentication
metadata:
  name: azure-servicebus-auth
  namespace: batch-processing
spec:
  podIdentity:
    provider: azure-workload
    identityId: /subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.ManagedIdentity/userAssignedIdentities/batch-processor-identity
```

---

## Azure Container Apps Configuration

### Container App Environment

```bicep
// container-app-env.bicep
resource containerAppEnv 'Microsoft.App/managedEnvironments@2023-05-01' = {
  name: 'batch-processing-env'
  location: location
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: logAnalytics.properties.customerId
        sharedKey: logAnalytics.listKeys().primarySharedKey
      }
    }
    workloadProfiles: [
      {
        name: 'Consumption'
        workloadProfileType: 'Consumption'
      }
      {
        name: 'Dedicated-D4'
        workloadProfileType: 'D4'
        minimumCount: 0
        maximumCount: 50
      }
    ]
  }
}
```

### Orleans Silo Container App

```bicep
// orleans-silo-app.bicep
resource orleansSilo 'Microsoft.App/containerApps@2023-05-01' = {
  name: 'orleans-silo'
  location: location
  properties: {
    managedEnvironmentId: containerAppEnv.id
    workloadProfileName: 'Dedicated-D4'

    configuration: {
      activeRevisionsMode: 'Single'
      ingress: {
        external: false
        targetPort: 8080
        transport: 'http'
      }
      secrets: [
        {
          name: 'mongodb-connection'
          value: mongoDbConnectionString
        }
      ]
    }

    template: {
      containers: [
        {
          name: 'silo'
          image: 'myregistry.azurecr.io/batch-processor:latest'
          resources: {
            cpu: json('2.0')
            memory: '4Gi'
          }
          env: [
            {
              name: 'ORLEANS_CLUSTER_ID'
              value: 'batch-cluster'
            }
            {
              name: 'MongoDB__ConnectionString'
              secretRef: 'mongodb-connection'
            }
          ]
          probes: [
            {
              type: 'Liveness'
              httpGet: {
                path: '/health/live'
                port: 8080
              }
              periodSeconds: 10
            }
            {
              type: 'Readiness'
              httpGet: {
                path: '/health/ready'
                port: 8080
              }
              periodSeconds: 5
            }
          ]
        }
      ]

      scale: {
        minReplicas: 2
        maxReplicas: 100

        rules: [
          {
            name: 'queue-scaling'
            azureQueue: {
              queueName: 'batch-requests'
              queueLength: 1000
              auth: [
                {
                  secretRef: 'storage-connection'
                  triggerParameter: 'connection'
                }
              ]
            }
          }
          {
            name: 'cpu-scaling'
            custom: {
              type: 'cpu'
              metadata: {
                type: 'Utilization'
                value: '70'
              }
            }
          }
        ]
      }
    }
  }
}
```

---

## Generic Kubernetes Configuration

### HPA with Custom Metrics

```yaml
# hpa-custom-metrics.yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: orleans-silo-hpa
  namespace: batch-processing
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: orleans-silo

  minReplicas: 2
  maxReplicas: 100

  metrics:
    # Queue-based scaling (requires custom metrics adapter)
    - type: External
      external:
        metric:
          name: batch_queue_depth
          selector:
            matchLabels:
              queue: batch-requests
        target:
          type: AverageValue
          averageValue: "1000"

    # CPU-based scaling
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70

    # Memory-based scaling
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 80

    # Orleans grain activations (custom metric)
    - type: Pods
      pods:
        metric:
          name: orleans_active_grains
        target:
          type: AverageValue
          averageValue: "5000"

  behavior:
    scaleUp:
      stabilizationWindowSeconds: 0
      policies:
        - type: Percent
          value: 100
          periodSeconds: 15
        - type: Pods
          value: 10
          periodSeconds: 15
      selectPolicy: Max

    scaleDown:
      stabilizationWindowSeconds: 300
      policies:
        - type: Percent
          value: 10
          periodSeconds: 60
      selectPolicy: Min
```

### Prometheus Custom Metrics Adapter

```yaml
# prometheus-adapter-config.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: prometheus-adapter-config
  namespace: monitoring
data:
  config.yaml: |
    rules:
      - seriesQuery: 'orleans_grain_activations{namespace="batch-processing"}'
        resources:
          overrides:
            namespace:
              resource: namespace
            pod:
              resource: pod
        name:
          matches: "orleans_grain_activations"
          as: "orleans_active_grains"
        metricsQuery: 'sum(<<.Series>>{<<.LabelMatchers>>}) by (<<.GroupBy>>)'

      - seriesQuery: 'batch_queue_messages_pending'
        resources:
          overrides:
            namespace:
              resource: namespace
        name:
          matches: "batch_queue_messages_pending"
          as: "batch_queue_depth"
        metricsQuery: 'sum(<<.Series>>{<<.LabelMatchers>>})'
```

---

## Orleans Cluster Elasticity

### Graceful Silo Shutdown

```csharp
// Program.cs
var builder = WebApplication.CreateBuilder(args);

builder.Host.UseOrleans((context, siloBuilder) =>
{
    siloBuilder
        .Configure<ClusterMembershipOptions>(options =>
        {
            // Faster failure detection for elastic scaling
            options.DefunctSiloCleanupPeriod = TimeSpan.FromMinutes(1);
            options.DefunctSiloExpiration = TimeSpan.FromMinutes(2);
            options.TableRefreshTimeout = TimeSpan.FromSeconds(10);
        })
        .Configure<SiloMessagingOptions>(options =>
        {
            // Allow time for graceful shutdown
            options.SystemResponseTimeout = TimeSpan.FromMinutes(2);
        });
});

var app = builder.Build();

// Admin endpoint for graceful drain
app.MapPost("/admin/drain", async (IGrainFactory grainFactory, ILogger<Program> logger) =>
{
    logger.LogInformation("Starting graceful drain...");

    // Signal all grains to stop accepting new work
    var managementGrain = grainFactory.GetGrain<IManagementGrain>(0);
    await managementGrain.SendControlCommandToProvider(
        "Orleans.Runtime.AdoNet",
        "drain",
        null);

    // Wait for active grains to complete
    await Task.Delay(TimeSpan.FromSeconds(30));

    return Results.Ok("Drain initiated");
});

// Health endpoints
app.MapHealthChecks("/health/live", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("live")
});

app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready")
});

app.Run();
```

### Dynamic Worker Pool Sizing

```csharp
// BatchProcessing.Grains/Services/DynamicWorkerPool.cs
public interface IDynamicWorkerPool
{
    int GetOptimalWorkerCount();
    Task<int> AdjustPoolSize(int targetSize);
}

public class DynamicWorkerPool : IDynamicWorkerPool
{
    private readonly IClusterClient _clusterClient;
    private readonly IOptions<WorkerPoolOptions> _options;
    private readonly ILogger<DynamicWorkerPool> _logger;

    private int _currentPoolSize;

    public int GetOptimalWorkerCount()
    {
        // Query cluster for available resources
        var siloCount = GetActiveSiloCount();
        var workersPerSilo = _options.Value.MaxWorkersPerSilo;

        // Scale workers based on silos
        return Math.Min(
            siloCount * workersPerSilo,
            _options.Value.MaxTotalWorkers);
    }

    public async Task<int> AdjustPoolSize(int targetSize)
    {
        var optimal = GetOptimalWorkerCount();
        var newSize = Math.Min(targetSize, optimal);

        if (newSize > _currentPoolSize)
        {
            _logger.LogInformation(
                "Scaling worker pool UP from {Current} to {Target}",
                _currentPoolSize, newSize);
        }
        else if (newSize < _currentPoolSize)
        {
            _logger.LogInformation(
                "Scaling worker pool DOWN from {Current} to {Target}",
                _currentPoolSize, newSize);
        }

        _currentPoolSize = newSize;
        return _currentPoolSize;
    }

    private int GetActiveSiloCount()
    {
        // Implementation depends on Orleans membership provider
        return _clusterClient
            .GetGrain<IManagementGrain>(0)
            .GetHosts(onlyActive: true)
            .Result
            .Count;
    }
}

public class WorkerPoolOptions
{
    public int MaxWorkersPerSilo { get; set; } = 100;
    public int MaxTotalWorkers { get; set; } = 10000;
    public int MinWorkers { get; set; } = 10;
}
```

### Backpressure Implementation

```csharp
// BatchProcessing.Grains/Coordination/BackpressureCoordinator.cs
public interface IBackpressureCoordinator : IGrainWithStringKey
{
    Task<bool> CanAcceptWork(int workUnits);
    Task ReportWorkCompleted(int workUnits);
    Task<BackpressureStatus> GetStatus();
}

public class BackpressureCoordinator : Grain, IBackpressureCoordinator
{
    private readonly IOptions<BackpressureOptions> _options;
    private readonly ILogger<BackpressureCoordinator> _logger;

    private int _pendingWorkUnits;
    private int _maxConcurrentWorkUnits;
    private DateTime _lastScaleRequest;

    public override async Task OnActivateAsync(CancellationToken cancellationToken)
    {
        // Dynamically calculate max based on cluster size
        await UpdateCapacity();

        // Periodically recalculate capacity
        RegisterTimer(
            _ => UpdateCapacity(),
            null,
            TimeSpan.FromSeconds(30),
            TimeSpan.FromSeconds(30));
    }

    public async Task<bool> CanAcceptWork(int workUnits)
    {
        var headroom = _maxConcurrentWorkUnits - _pendingWorkUnits;

        if (workUnits <= headroom)
        {
            _pendingWorkUnits += workUnits;
            return true;
        }

        // Request scale-up if we're at capacity
        if (DateTime.UtcNow - _lastScaleRequest > TimeSpan.FromMinutes(1))
        {
            _logger.LogWarning(
                "Backpressure active: {Pending}/{Max} work units. Requesting scale-up.",
                _pendingWorkUnits, _maxConcurrentWorkUnits);

            await RequestScaleUp();
            _lastScaleRequest = DateTime.UtcNow;
        }

        return false;
    }

    public Task ReportWorkCompleted(int workUnits)
    {
        _pendingWorkUnits = Math.Max(0, _pendingWorkUnits - workUnits);
        return Task.CompletedTask;
    }

    public Task<BackpressureStatus> GetStatus()
    {
        return Task.FromResult(new BackpressureStatus
        {
            PendingWorkUnits = _pendingWorkUnits,
            MaxWorkUnits = _maxConcurrentWorkUnits,
            UtilizationPercent = (double)_pendingWorkUnits / _maxConcurrentWorkUnits * 100,
            IsThrottling = _pendingWorkUnits >= _maxConcurrentWorkUnits * 0.9
        });
    }

    private async Task UpdateCapacity()
    {
        var management = GrainFactory.GetGrain<IManagementGrain>(0);
        var hosts = await management.GetHosts(onlyActive: true);
        var siloCount = hosts.Count;

        _maxConcurrentWorkUnits = siloCount * _options.Value.WorkUnitsPerSilo;
    }

    private async Task RequestScaleUp()
    {
        // Emit metric that KEDA/HPA will use to scale
        // This is picked up by Prometheus and triggers scaling
        var metrics = GrainFactory.GetGrain<IMetricsGrain>(0);
        await metrics.RecordScaleRequest(_pendingWorkUnits, _maxConcurrentWorkUnits);
    }
}

public record BackpressureStatus
{
    public int PendingWorkUnits { get; init; }
    public int MaxWorkUnits { get; init; }
    public double UtilizationPercent { get; init; }
    public bool IsThrottling { get; init; }
}

public class BackpressureOptions
{
    public int WorkUnitsPerSilo { get; set; } = 5000;
    public double ThrottleThreshold { get; set; } = 0.9;
}
```

---

## Database Scaling Strategies

### MongoDB Atlas Auto-Scaling

```csharp
// appsettings.Production.json
{
  "MongoDB": {
    "ConnectionString": "mongodb+srv://cluster0.xxxxx.mongodb.net",
    "DatabaseName": "batch_processing",
    "Options": {
      "MinConnectionPoolSize": 10,
      "MaxConnectionPoolSize": 500,
      "WaitQueueTimeout": "30s",
      "ServerSelectionTimeout": "10s",
      "RetryWrites": true,
      "RetryReads": true,
      "WriteConcern": "majority",
      "ReadPreference": "secondaryPreferred"
    }
  }
}
```

### MongoDB Atlas Scaling Tiers

| Tier | Max Connections | IOPS | Throughput | Cost/Month |
|------|-----------------|------|------------|------------|
| M10 | 1,500 | 3,000 | ~5,000/sec | ~$60 |
| M30 | 3,000 | 6,000 | ~15,000/sec | ~$400 |
| M40 | 4,000 | 8,000 | ~25,000/sec | ~$1,000 |
| M50 | 6,000 | 12,000 | ~40,000/sec | ~$2,000 |
| M60 (sharded) | 16,000+ | 24,000+ | ~100,000+/sec | ~$5,000+ |

### Cosmos DB Auto-Scale Configuration

```bicep
// cosmos-db.bicep
resource cosmosAccount 'Microsoft.DocumentDB/databaseAccounts@2023-04-15' = {
  name: 'batch-processing-cosmos'
  location: location
  kind: 'MongoDB'
  properties: {
    databaseAccountOfferType: 'Standard'
    enableAutomaticFailover: true
    capabilities: [
      { name: 'EnableMongo' }
      { name: 'EnableServerless' }  // For variable workloads
    ]
  }
}

resource database 'Microsoft.DocumentDB/databaseAccounts/mongodbDatabases@2023-04-15' = {
  parent: cosmosAccount
  name: 'batch_processing'
  properties: {
    resource: {
      id: 'batch_processing'
    }
    options: {
      autoscaleSettings: {
        maxThroughput: 100000  // Auto-scales 10% to 100% of this
      }
    }
  }
}
```

### Cosmos DB RU Scaling

| Max RU/s | Min RU/s (10%) | Est. Writes/sec | Idle Cost | Peak Cost |
|----------|----------------|-----------------|-----------|-----------|
| 10,000 | 1,000 | ~1,000 | ~$60 | ~$600 |
| 50,000 | 5,000 | ~5,000 | ~$300 | ~$3,000 |
| 100,000 | 10,000 | ~10,000 | ~$600 | ~$6,000 |
| 500,000 | 50,000 | ~50,000 | ~$3,000 | ~$30,000 |

---

## Message Broker Scaling

### Azure Event Hubs (Option C)

```bicep
// event-hubs.bicep
resource eventHubNamespace 'Microsoft.EventHub/namespaces@2023-01-01-preview' = {
  name: 'batch-processing-eh'
  location: location
  sku: {
    name: 'Premium'  // Required for scaling
    tier: 'Premium'
    capacity: 1  // Processing Units, auto-scales
  }
  properties: {
    isAutoInflateEnabled: true
    maximumThroughputUnits: 20  // Max PUs
  }
}

resource recordsEventHub 'Microsoft.EventHub/namespaces/eventhubs@2023-01-01-preview' = {
  parent: eventHubNamespace
  name: 'records'
  properties: {
    partitionCount: 32  // Fixed at creation, plan ahead
    messageRetentionInDays: 7
  }
}

resource scenarioResultsEventHub 'Microsoft.EventHub/namespaces/eventhubs@2023-01-01-preview' = {
  parent: eventHubNamespace
  name: 'scenario-results'
  properties: {
    partitionCount: 64
    messageRetentionInDays: 7
  }
}
```

### Event Hubs Throughput Tiers

| PUs | Partitions | Ingress | Egress | Idle Cost | Peak Cost |
|-----|------------|---------|--------|-----------|-----------|
| 1 | 32 | 1 MB/s | 2 MB/s | ~$700 | ~$700 |
| 4 | 64 | 4 MB/s | 8 MB/s | ~$700 | ~$2,800 |
| 8 | 128 | 8 MB/s | 16 MB/s | ~$700 | ~$5,600 |
| 16 | 256 | 16 MB/s | 32 MB/s | ~$700 | ~$11,200 |

### Kafka on Kubernetes (Alternative)

```yaml
# kafka-cluster.yaml (Strimzi operator)
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: batch-kafka
spec:
  kafka:
    version: 3.6.0
    replicas: 3
    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
    config:
      auto.create.topics.enable: false
      num.partitions: 32
      default.replication.factor: 3
      min.insync.replicas: 2
    storage:
      type: jbod
      volumes:
        - id: 0
          type: persistent-claim
          size: 100Gi
          class: managed-premium
    resources:
      requests:
        memory: 4Gi
        cpu: 2
      limits:
        memory: 8Gi
        cpu: 4

  zookeeper:
    replicas: 3
    storage:
      type: persistent-claim
      size: 10Gi
      class: managed-premium
```

---

## Cost Optimization

### Scaling Cost Matrix

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         MONTHLY COST BY STATE                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  Component          │ Idle State │ Light Load │ Medium Load │ Peak Load    │
│  ───────────────────┼────────────┼────────────┼─────────────┼──────────────│
│                                                                              │
│  OPTION A (Inline)                                                          │
│  ───────────────────┼────────────┼────────────┼─────────────┼──────────────│
│  AKS Nodes          │ $50        │ $200       │ $500        │ $2,000       │
│  MongoDB Atlas      │ $60        │ $200       │ $500        │ $1,000       │
│  Networking         │ $10        │ $50        │ $100        │ $300         │
│  ───────────────────┼────────────┼────────────┼─────────────┼──────────────│
│  TOTAL              │ $120       │ $450       │ $1,100      │ $3,300       │
│                                                                              │
│  OPTION B (Fan-Out)                                                         │
│  ───────────────────┼────────────┼────────────┼─────────────┼──────────────│
│  AKS Nodes          │ $75        │ $300       │ $800        │ $3,000       │
│  MongoDB Atlas      │ $60        │ $200       │ $500        │ $1,000       │
│  Redis Cache        │ $50        │ $100       │ $200        │ $500         │
│  Networking         │ $15        │ $75        │ $150        │ $500         │
│  ───────────────────┼────────────┼────────────┼─────────────┼──────────────│
│  TOTAL              │ $200       │ $675       │ $1,650      │ $5,000       │
│                                                                              │
│  OPTION C (Streaming)                                                       │
│  ───────────────────┼────────────┼────────────┼─────────────┼──────────────│
│  AKS Nodes          │ $100       │ $400       │ $1,200      │ $5,000       │
│  MongoDB/Cosmos     │ $100       │ $300       │ $800        │ $2,000       │
│  Event Hubs/Kafka   │ $700       │ $700       │ $1,400      │ $5,600       │
│  Redis Cache        │ $50        │ $100       │ $200        │ $500         │
│  Networking         │ $50        │ $150       │ $400        │ $1,400       │
│  ───────────────────┼────────────┼────────────┼─────────────┼──────────────│
│  TOTAL              │ $1,000     │ $1,650     │ $4,000      │ $14,500      │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Cost Optimization Strategies

```csharp
// BatchProcessing.Infrastructure/CostOptimization/ScaleScheduler.cs
public class ScaleScheduler : BackgroundService
{
    private readonly IKubernetesClient _k8s;
    private readonly IOptions<ScaleScheduleOptions> _options;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var schedule = GetCurrentSchedule();

            await _k8s.ScaleDeploymentAsync(
                "orleans-silo",
                "batch-processing",
                schedule.MinReplicas,
                schedule.MaxReplicas);

            await Task.Delay(TimeSpan.FromMinutes(5), stoppingToken);
        }
    }

    private ScaleSchedule GetCurrentSchedule()
    {
        var now = DateTime.UtcNow;
        var hour = now.Hour;
        var dayOfWeek = now.DayOfWeek;

        // Weekend: minimal resources
        if (dayOfWeek is DayOfWeek.Saturday or DayOfWeek.Sunday)
        {
            return new ScaleSchedule(MinReplicas: 2, MaxReplicas: 10);
        }

        // Business hours (8 AM - 6 PM UTC): full capacity
        if (hour >= 8 && hour < 18)
        {
            return new ScaleSchedule(MinReplicas: 5, MaxReplicas: 100);
        }

        // Off-hours: reduced capacity
        return new ScaleSchedule(MinReplicas: 2, MaxReplicas: 25);
    }
}

public record ScaleSchedule(int MinReplicas, int MaxReplicas);
```

### Spot/Preemptible Instances

```yaml
# spot-node-pool.yaml
apiVersion: containerservice.azure.com/v1
kind: AgentPool
metadata:
  name: spot-workers
spec:
  vmSize: Standard_D4s_v5
  scaleSetPriority: Spot
  spotMaxPrice: -1  # Pay up to on-demand price
  scaleSetEvictionPolicy: Delete
  minCount: 0
  maxCount: 50
  enableAutoScaling: true
  nodeLabels:
    kubernetes.azure.com/scalesetpriority: spot
  nodeTaints:
    - key: kubernetes.azure.com/scalesetpriority
      value: spot
      effect: NoSchedule
```

```yaml
# orleans-silo-spot.yaml
spec:
  template:
    spec:
      tolerations:
        - key: kubernetes.azure.com/scalesetpriority
          value: spot
          effect: NoSchedule
      affinity:
        nodeAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 1
              preference:
                matchExpressions:
                  - key: kubernetes.azure.com/scalesetpriority
                    operator: In
                    values:
                      - spot
```

---

## Monitoring & Alerts

### Prometheus Metrics for Scaling

```csharp
// BatchProcessing.Grains/Metrics/ScalingMetrics.cs
public static class ScalingMetrics
{
    private static readonly Counter BatchesSubmitted = Metrics
        .CreateCounter("batch_batches_submitted_total", "Total batches submitted");

    private static readonly Gauge PendingRecords = Metrics
        .CreateGauge("batch_pending_records", "Records waiting to be processed");

    private static readonly Gauge ActiveWorkers = Metrics
        .CreateGauge("batch_active_workers", "Currently active worker grains");

    private static readonly Gauge SiloCount = Metrics
        .CreateGauge("batch_silo_count", "Number of active silos");

    private static readonly Histogram ProcessingTime = Metrics
        .CreateHistogram(
            "batch_record_processing_seconds",
            "Time to process a single record",
            new HistogramConfiguration
            {
                Buckets = Histogram.ExponentialBuckets(0.01, 2, 10)
            });

    private static readonly Gauge BackpressureUtilization = Metrics
        .CreateGauge(
            "batch_backpressure_utilization",
            "Current backpressure utilization (0-1)");
}
```

### Grafana Dashboard

```json
{
  "dashboard": {
    "title": "Orleans Batch Processing - Scaling",
    "panels": [
      {
        "title": "Cluster Scale",
        "type": "timeseries",
        "targets": [
          {
            "expr": "batch_silo_count",
            "legendFormat": "Silos"
          },
          {
            "expr": "batch_active_workers",
            "legendFormat": "Active Workers"
          }
        ]
      },
      {
        "title": "Throughput",
        "type": "stat",
        "targets": [
          {
            "expr": "rate(batch_records_processed_total[5m])",
            "legendFormat": "Records/sec"
          }
        ]
      },
      {
        "title": "Backpressure",
        "type": "gauge",
        "targets": [
          {
            "expr": "batch_backpressure_utilization * 100",
            "legendFormat": "Utilization %"
          }
        ],
        "fieldConfig": {
          "defaults": {
            "thresholds": {
              "steps": [
                { "value": 0, "color": "green" },
                { "value": 70, "color": "yellow" },
                { "value": 90, "color": "red" }
              ]
            }
          }
        }
      },
      {
        "title": "Scale Events",
        "type": "logs",
        "targets": [
          {
            "expr": "{job=\"orleans-silo\"} |= \"Scaling\""
          }
        ]
      }
    ]
  }
}
```

### Azure Monitor Alerts

```bicep
// alerts.bicep
resource scaleUpAlert 'Microsoft.Insights/metricAlerts@2018-03-01' = {
  name: 'batch-high-queue-depth'
  location: 'global'
  properties: {
    severity: 2
    enabled: true
    scopes: [containerApp.id]
    evaluationFrequency: 'PT1M'
    windowSize: 'PT5M'
    criteria: {
      'odata.type': 'Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria'
      allOf: [
        {
          name: 'HighQueueDepth'
          metricName: 'QueueLength'
          operator: 'GreaterThan'
          threshold: 10000
          timeAggregation: 'Average'
        }
      ]
    }
    actions: [
      {
        actionGroupId: actionGroup.id
      }
    ]
  }
}

resource scaleDownAlert 'Microsoft.Insights/metricAlerts@2018-03-01' = {
  name: 'batch-idle-cluster'
  location: 'global'
  properties: {
    severity: 3
    enabled: true
    scopes: [containerApp.id]
    evaluationFrequency: 'PT5M'
    windowSize: 'PT15M'
    criteria: {
      'odata.type': 'Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria'
      allOf: [
        {
          name: 'IdleCluster'
          metricName: 'CpuUsage'
          operator: 'LessThan'
          threshold: 10
          timeAggregation: 'Average'
        }
      ]
    }
    actions: [
      {
        actionGroupId: actionGroup.id
      }
    ]
  }
}
```

---

## Implementation Patterns

### Pre-Warming on Batch Submit

```csharp
// BatchProcessing.Api/Controllers/BatchController.cs
[ApiController]
[Route("api/[controller]")]
public class BatchController : ControllerBase
{
    private readonly IClusterClient _clusterClient;
    private readonly IScaleManager _scaleManager;

    [HttpPost]
    public async Task<ActionResult<BatchSubmitResponse>> SubmitBatch(
        BatchSubmitRequest request)
    {
        // Calculate expected resource needs
        var expectedRecords = request.RecordCount;
        var expectedScenarios = request.ScenarioIds.Count;
        var totalWorkUnits = expectedRecords * expectedScenarios;

        // Pre-warm the cluster before processing starts
        var targetSilos = CalculateTargetSilos(totalWorkUnits);
        await _scaleManager.EnsureMinimumSilos(targetSilos);

        // Submit to processing queue
        var batchId = Guid.NewGuid();
        var coordinator = _clusterClient.GetGrain<IBatchCoordinatorGrain>(batchId);

        await coordinator.Initialize(new BatchConfig
        {
            RecordCount = expectedRecords,
            ScenarioIds = request.ScenarioIds,
            SourceQuery = request.SourceQuery
        });

        // Start processing (non-blocking)
        _ = coordinator.StartProcessing();

        return Ok(new BatchSubmitResponse
        {
            BatchId = batchId,
            EstimatedSilos = targetSilos,
            Status = "Processing"
        });
    }

    private int CalculateTargetSilos(int workUnits)
    {
        const int WorkUnitsPerSilo = 5000;
        var silos = (int)Math.Ceiling((double)workUnits / WorkUnitsPerSilo);
        return Math.Clamp(silos, 2, 100);  // Min 2 for HA, max 100
    }
}
```

### Scale Manager Implementation

```csharp
// BatchProcessing.Infrastructure/Scaling/KubernetesScaleManager.cs
public interface IScaleManager
{
    Task<int> GetCurrentSiloCount();
    Task EnsureMinimumSilos(int count);
    Task ScaleToZeroWhenIdle();
}

public class KubernetesScaleManager : IScaleManager
{
    private readonly IKubernetes _k8sClient;
    private readonly IOptions<ScaleManagerOptions> _options;
    private readonly ILogger<KubernetesScaleManager> _logger;

    public async Task<int> GetCurrentSiloCount()
    {
        var deployment = await _k8sClient.AppsV1.ReadNamespacedDeploymentAsync(
            _options.Value.DeploymentName,
            _options.Value.Namespace);

        return deployment.Status.ReadyReplicas ?? 0;
    }

    public async Task EnsureMinimumSilos(int count)
    {
        var current = await GetCurrentSiloCount();

        if (current >= count)
        {
            _logger.LogInformation(
                "Cluster already has {Current} silos, requested {Requested}",
                current, count);
            return;
        }

        _logger.LogInformation(
            "Pre-warming cluster from {Current} to {Target} silos",
            current, count);

        var patch = new V1Patch(
            new { spec = new { replicas = count } },
            V1Patch.PatchType.MergePatch);

        await _k8sClient.AppsV1.PatchNamespacedDeploymentScaleAsync(
            patch,
            _options.Value.DeploymentName,
            _options.Value.Namespace);

        // Wait for scale-up (with timeout)
        var timeout = TimeSpan.FromMinutes(5);
        var sw = Stopwatch.StartNew();

        while (sw.Elapsed < timeout)
        {
            var ready = await GetCurrentSiloCount();
            if (ready >= count)
            {
                _logger.LogInformation(
                    "Cluster scaled to {Count} silos in {Elapsed}",
                    ready, sw.Elapsed);
                return;
            }

            await Task.Delay(TimeSpan.FromSeconds(5));
        }

        _logger.LogWarning(
            "Cluster scale-up timed out after {Timeout}",
            timeout);
    }

    public async Task ScaleToZeroWhenIdle()
    {
        // Check for active batches
        var hasActiveWork = await CheckForActiveWork();

        if (!hasActiveWork)
        {
            _logger.LogInformation("No active work, scaling to minimum");

            var patch = new V1Patch(
                new { spec = new { replicas = _options.Value.MinReplicas } },
                V1Patch.PatchType.MergePatch);

            await _k8sClient.AppsV1.PatchNamespacedDeploymentScaleAsync(
                patch,
                _options.Value.DeploymentName,
                _options.Value.Namespace);
        }
    }

    private async Task<bool> CheckForActiveWork()
    {
        // Query Orleans management grain or metrics
        // Implementation depends on your tracking mechanism
        return false;
    }
}

public class ScaleManagerOptions
{
    public string DeploymentName { get; set; } = "orleans-silo";
    public string Namespace { get; set; } = "batch-processing";
    public int MinReplicas { get; set; } = 2;
    public int MaxReplicas { get; set; } = 100;
}
```

### Idle Detection and Scale-Down

```csharp
// BatchProcessing.Infrastructure/Scaling/IdleDetector.cs
public class IdleDetector : BackgroundService
{
    private readonly IScaleManager _scaleManager;
    private readonly IClusterClient _clusterClient;
    private readonly IOptions<IdleDetectorOptions> _options;
    private readonly ILogger<IdleDetector> _logger;

    private DateTime _lastActivityTime = DateTime.UtcNow;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var hasActivity = await CheckForActivity();

                if (hasActivity)
                {
                    _lastActivityTime = DateTime.UtcNow;
                }
                else
                {
                    var idleDuration = DateTime.UtcNow - _lastActivityTime;

                    if (idleDuration > _options.Value.IdleThreshold)
                    {
                        _logger.LogInformation(
                            "Cluster idle for {Duration}, initiating scale-down",
                            idleDuration);

                        await _scaleManager.ScaleToZeroWhenIdle();

                        // Reset to prevent repeated scale-down attempts
                        _lastActivityTime = DateTime.UtcNow;
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in idle detection");
            }

            await Task.Delay(_options.Value.CheckInterval, stoppingToken);
        }
    }

    private async Task<bool> CheckForActivity()
    {
        // Check multiple signals for activity
        var management = _clusterClient.GetGrain<IManagementGrain>(0);
        var stats = await management.GetSimpleGrainStatistics();

        // Active if any worker grains exist
        var workerCount = stats
            .Where(s => s.GrainType.Contains("Worker"))
            .Sum(s => s.ActivationCount);

        return workerCount > 0;
    }
}

public class IdleDetectorOptions
{
    public TimeSpan IdleThreshold { get; set; } = TimeSpan.FromMinutes(10);
    public TimeSpan CheckInterval { get; set; } = TimeSpan.FromMinutes(1);
}
```

---

## Quick Reference

### Scaling Cheat Sheet

| Scenario | Action | Expected Time |
|----------|--------|---------------|
| Batch submitted | Pre-warm to calculated silos | 30-60 sec |
| Queue depth > 1000 | Scale up by 50% | 30 sec |
| CPU > 70% | Scale up by 2 pods | 30 sec |
| Idle 10 min | Scale to minimum (2) | Immediate |
| Weekend | Reduce max replicas | Scheduled |

### Recommended Starting Configuration

```yaml
# For 40K records, 7 scenarios (280K work units)
minReplicas: 2
maxReplicas: 25
targetWorkUnitsPerSilo: 5000
scaleUpCooldown: 0s
scaleDownCooldown: 300s
preWarmOnSubmit: true
```

### Cost-Optimized Configuration

```yaml
# For cost-sensitive deployments
minReplicas: 2
maxReplicas: 10
useSpotInstances: true
scheduleBasedScaling: true
businessHoursMax: 10
offHoursMax: 5
weekendMax: 3
```

### Maximum Throughput Configuration

```yaml
# For maximum performance (Option C)
minReplicas: 8
maxReplicas: 128
kafkaPartitions: 64
cosmosMaxRUs: 100000
preWarmBuffer: 20%
scaleUpAggressive: true
```
