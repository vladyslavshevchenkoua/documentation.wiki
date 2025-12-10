## Component Diagram

<img width="1710" height="1447" alt="casino-architecture drawio" src="https://github.com/user-attachments/assets/8d6798a2-af99-428d-9a6b-86076cda2a1e" />

## Architecture Principles

### Database Per Service Pattern
Each microservice owns its own database tables. No shared tables or cross-service foreign keys.

| Service | Database Tables Owned | Data Ownership | SQL Schema |
|---------|----------------------|----------------|------------|
| **Auth Service** | users, auth_sessions | User authentication & authorization | [auth_service.sql](../database/schemas/auth_service.sql) |
| **Wallet Service** | wallets, wallet_transactions, outbox_events | Real money wallets (fiat & crypto) | [wallet_service.sql](../database/schemas/wallet_service.sql) |
| **Bonus Service** | bonus_accounts, wager_progress, bonus_campaigns, outbox_events | Bonus accounts, wager tracking | [bonus_service.sql](../database/schemas/bonus_service.sql) |
| **Game Service** | game_rounds, game_sessions, games, outbox_events | Game rounds, session management | [game_service.sql](../database/schemas/game_service.sql) |
| **Payment Service** | payment_transactions, payment_methods, outbox_events | Deposits, withdrawals | [payment_service.sql](../database/schemas/payment_service.sql) |
| **Transaction Service** | transactions, saga_instances, saga_events, idempotency_keys, outbox_events | Centralized transaction records, saga orchestration, idempotency | [transaction_service.sql](../database/schemas/transaction_service.sql) |
| **User Service** | user_profiles, user_preferences, user_documents | User profile data | [user_service.sql](../database/schemas/user_service.sql) |
| **Analytics Service** | user_analytics, game_analytics, financial_analytics | Denormalized read models | [analytics_service.sql](../database/schemas/analytics_service.sql) |

### Event-Driven Communication
All inter-service communication happens via Kafka events (asynchronous):

```
┌──────────────────┐
│ Payment Service  │
└────────┬─────────┘
         │ publishes DepositCompleted event
         ▼
    ┌────────┐
    │ Kafka  │
    └───┬────┘
        │ distributes to subscribers
        ├──────────────┬────────────────┐
        ▼              ▼                ▼
┌──────────────┐ ┌──────────────┐ ┌──────────────┐
│Wallet Service│ │Bonus Service │ │Transaction   │
│(subscribes)  │ │(subscribes)  │ │Service       │
└──────────────┘ └──────────────┘ └──────────────┘
```

### Saga Pattern for Distributed Transactions

**Example: Deposit + Bonus Activation Saga**

```
Step 1: Payment Service
  ├─ UPDATE payment_transactions (own DB)
  ├─ INSERT INTO outbox_events (DepositCompleted)
  └─ COMMIT
        │
        ▼ (Outbox Poller publishes to Kafka)

Step 2: Wallet Service
  ├─ UPDATE wallets (own DB)
  ├─ INSERT INTO outbox_events (WalletCredited)
  └─ COMMIT
        │
        ▼

Step 3: Bonus Service
  ├─ INSERT INTO bonus_accounts (own DB)
  ├─ INSERT INTO outbox_events (BonusActivated)
  └─ COMMIT
        │
        ▼

Step 4: Transaction Service
  ├─ UPDATE saga_instances (status: completed)
  └─ COMMIT
```

### Transactional Outbox Pattern

Each service ensures reliable event publishing:

```sql
-- Within same database transaction:
BEGIN TRANSACTION;
  -- 1. Business logic
  UPDATE wallets SET balance = balance + 100 WHERE user_id = '123';

  -- 2. Insert event into outbox (atomically)
  INSERT INTO outbox_events (event_type, aggregate_id, payload)
  VALUES ('WalletCredited', 'wallet-123', '{"userId":"123","amount":100}');
COMMIT;

-- Separate Outbox Poller process:
-- Reads pending events from outbox_events
-- Publishes to Kafka
-- Marks as 'published' on success
```

### Service-Owned Cache Namespaces

Each service manages its own Redis cache namespace:

| Service | Redis Namespace | Cached Data |
|---------|----------------|-------------|
| **Wallet Service** | `wallet:*` | Wallet balances, transaction history |
| **Bonus Service** | `bonus:*` | Active bonus accounts, wager progress |
| **Game Service** | `game:*` | Active game sessions, round data |
| **Transaction Service** | `saga:*`, `idem:*` | Saga state, idempotency keys |

## Communication Patterns

### Synchronous (HTTP/REST)
Used only for:
- User → API Gateway → Service (direct user requests)
- Game Provider → API Gateway → Game Service (game provider callbacks)

### Asynchronous (Kafka Events)
Used for:
- Service-to-service communication
- Saga orchestration
- Analytics and reporting
- Notifications

## Scalability

### Target Load Capacity
- **100,000 daily active users**
- **200 bets per user per day**
- **Total: 20,000,000 bets/day** (~231 bets/second average, ~1,000 bets/second peak)

### Horizontal Scaling Strategy

Each service can scale independently based on load:

```
┌─────────────────────────────────────────────────────────────┐
│                    Load Balancer (API Gateway)              │
└──────────┬──────────────┬──────────────┬────────────────────┘
           │              │              │
    ┌──────▼─────┐ ┌─────▼──────┐ ┌────▼───────┐
    │ Game Svc   │ │ Game Svc   │ │ Game Svc   │  (10 instances - highest load)
    │ Instance 1 │ │ Instance 2 │ │ Instance N │
    └────────────┘ └────────────┘ └────────────┘
           │              │              │
           └──────────────┴──────────────┘
                         │
                    ┌────▼─────┐
                    │ Game DB  │
                    │(Sharded) │
                    └──────────┘
```

**Service Instance Scaling:**

| Service | Instances | Load Profile | Scaling Trigger |
|---------|-----------|--------------|----------------|
| **Game Service** | 10-20 | Highest (handles all bets) | CPU > 70%, Requests > 100/sec |
| **Bonus Service** | 5-10 | High (bet processing, wager tracking) | CPU > 70%, DB connections > 80% |
| **Wallet Service** | 5-8 | Medium (balance queries, updates) | CPU > 60%, Redis latency > 10ms |
| **Payment Service** | 3-5 | Low (deposits/withdrawals less frequent) | Queue depth > 100 |
| **Transaction Service** | 5-8 | Medium (saga orchestration) | Kafka lag > 1000 messages |
| **Auth Service** | 3-5 | Low (login, token refresh) | CPU > 60% |
| **User Service** | 2-3 | Low (profile queries) | CPU > 50% |
| **Analytics Service** | 2-4 | Low (async event processing) | Kafka lag > 5000 messages |

### Database Sharding Strategy

**Game Service Database (Highest Load):**
```sql
-- Shard by user_id (consistent hashing)
-- 4 shards for 100k users = ~25k users per shard

Shard 1: user_id hash % 4 = 0  (game_rounds, game_sessions)
Shard 2: user_id hash % 4 = 1
Shard 3: user_id hash % 4 = 2
Shard 4: user_id hash % 4 = 3

-- Each shard handles ~5M bets/day = ~58 writes/second
-- Read/Write ratio: 1:3 (for each bet: 1 write, 3 reads for validation)
```

**Bonus Service Database:**
```sql
-- Shard by user_id
-- 2 shards for 100k users

Shard 1: user_id hash % 2 = 0  (bonus_accounts, wager_progress)
Shard 2: user_id hash % 2 = 1

-- Each shard: ~50k users, ~10M wager updates/day
```

**Wallet Service Database:**
```sql
-- Shard by user_id
-- 2 shards

Shard 1: wallets for users hash % 2 = 0
Shard 2: wallets for users hash % 2 = 1

-- Lower write load (only deposits, withdrawals, bonus payouts)
```

### Redis Cache Strategy

**Multi-level caching to reduce database load:**

```
┌──────────────────────────────────────────────────────────┐
│                  Request Flow with Caching                │
└──────────────────────────────────────────────────────────┘

Game Service receives bet request
        │
        ▼
Check Redis: bonus:{userId}  ← Cache Hit 95% (TTL: 60s)
        │
        ├─ HIT → Use cached bonus account data (0.5ms latency)
        │
        └─ MISS → Query Bonus DB → Cache result (5ms latency)
                        │
                        ▼
                  Return to game
```

**Redis Cluster Configuration:**
- **6 nodes**: 3 primary + 3 replica (high availability)
- **Memory per node**: 16GB (total 48GB usable)
- **Eviction policy**: LRU (Least Recently Used)
- **Data stored**:
  - Active bonus accounts: ~50k accounts × 1KB = 50MB
  - Active game sessions: ~20k sessions × 2KB = 40MB
  - Wallet balances: ~100k wallets × 0.5KB = 50MB
  - Idempotency keys (24h TTL): ~20M keys × 100B = 2GB
  - **Total: ~2.5GB** (plenty of headroom)

### Kafka Partitioning Strategy

**High-throughput event processing:**

```
Topic: game-events (20M events/day = 231 events/sec average)
├─ Partition 0: user_id hash % 10 = 0  (2M events/day)
├─ Partition 1: user_id hash % 10 = 1
├─ Partition 2: user_id hash % 10 = 2
├─ ...
└─ Partition 9: user_id hash % 10 = 9

Consumer Group: bonus-service (5 instances)
├─ Instance 1: consumes partitions 0, 1
├─ Instance 2: consumes partitions 2, 3
├─ Instance 3: consumes partitions 4, 5
├─ Instance 4: consumes partitions 6, 7
└─ Instance 5: consumes partitions 8, 9
```

**Kafka Configuration:**
- **Brokers**: 3 brokers (replication factor: 3)
- **Retention**: 7 days (compliance + replay capability)
- **Batch size**: 16KB (optimize throughput)
- **Compression**: LZ4 (fast compression, ~40% size reduction)
- **Expected throughput**:
  - 20M events/day = 231 events/sec average
  - Peak: 1000 events/sec (5-10 MB/sec compressed)

### Database Connection Pooling

**PgBouncer configuration per service:**

```javascript
// Game Service (highest load)
{
  "pool_mode": "transaction",  // Connection reuse per transaction
  "max_client_conn": 1000,     // Max connections from app
  "default_pool_size": 50,     // Pool size per DB shard
  "reserve_pool_size": 10      // Emergency connections
}

// With 4 shards: 4 × 50 = 200 DB connections total
// Handles 1000 concurrent requests with connection reuse
```

### Performance Optimization

**Read/Write Separation:**
```
Game Service (10 instances)
    │
    ├─── Writes → Primary DB (Shard 1-4)
    │
    └─── Reads → Read Replicas (2 replicas per shard)
                  └─ Load balanced across replicas
                     └─ 95% of reads served from cache (Redis)
```

**Database Indexes for High-Load Queries:**
```sql
-- Game rounds (most frequent query: bet validation)
CREATE INDEX CONCURRENTLY idx_game_rounds_user_active
ON game_rounds(user_id, status)
WHERE status = 'pending';

-- Bonus accounts (bet deduction lookup)
CREATE INDEX CONCURRENTLY idx_bonus_active_user
ON bonus_accounts(user_id, status)
WHERE status = 'active';

-- Wager progress (frequent updates)
CREATE INDEX CONCURRENTLY idx_wager_progress_bonus
ON wager_progress(bonus_account_id)
WHERE completed_at IS NULL;
```

### Auto-Scaling Configuration

**Kubernetes HPA (Horizontal Pod Autoscaler):**

```yaml
# Game Service (most critical)
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: game-service-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: game-service
  minReplicas: 10
  maxReplicas: 20
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  - type: Resource
    resource:
      name: memory
      target:
        type: Utilization
        averageUtilization: 80
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 60  # Wait 1 min before scaling up
      policies:
      - type: Percent
        value: 50    # Scale up by 50% at a time
        periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300  # Wait 5 min before scaling down
      policies:
      - type: Pods
        value: 1     # Scale down 1 pod at a time
        periodSeconds: 120
```

### Load Distribution

**Peak Load Handling (1000 bets/second):**

```
1000 bets/sec ÷ 10 Game Service instances = 100 bets/sec per instance

Each bet request:
├─ Redis cache check (0.5ms) ← 95% hit rate
├─ DB query if cache miss (5ms) ← 5% of requests
├─ Bonus deduction (2ms DB write)
├─ Kafka event publish (1ms)
└─ Total: ~4ms average per bet

Per instance capacity: 1000ms ÷ 4ms = 250 bets/sec
Safety margin: 100 bets/sec actual ÷ 250 bets/sec capacity = 40% utilization ✓
```

### Monitoring & Alerts

**Key Metrics:**
- **Latency**: p95 < 50ms, p99 < 100ms
- **Throughput**: Bets/second per service
- **Error Rate**: < 0.1% failed requests
- **Kafka Lag**: < 1000 messages per consumer group
- **Database Connections**: < 80% pool utilization
- **Cache Hit Rate**: > 95%

**Auto-scaling triggers:**
- CPU > 70% for 2 minutes → scale up
- CPU < 30% for 5 minutes → scale down
- Queue depth > 100 → scale up consumers
- Kafka lag > 1000 → scale up consumers

## Key Benefits

- ✅ **True Microservices**: Each service is independently deployable
- ✅ **No Distributed Transactions**: Saga pattern ensures eventual consistency
- ✅ **Fault Isolation**: Service failure doesn't cascade
- ✅ **Independent Scaling**: Scale only what needs scaling
- ✅ **Technology Flexibility**: Each service can use different tech stack
- ✅ **Data Ownership**: Clear boundaries, no table sharing
- ✅ **Event-Driven**: Loose coupling via async events


**Document Version:** 1.0
**Last Updated:** 2025-10-11
**Author:** Vladyslav Shevchenko  (https://www.linkedin.com/in/vladyslav-shevchenko-ua/)