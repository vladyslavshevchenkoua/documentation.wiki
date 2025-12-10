## Overview

This comprehensive document describes all major user flows and interactions within the online casino system, from initial login through game play, betting mechanics, and bonus management. Each flow includes detailed Mermaid sequence diagrams followed by step-by-step explanations.

### System Architecture Summary

The casino platform is built on a **true microservices architecture** with **database-per-service**, **event-driven communication**, and **saga-based distributed transactions**:

| Component | Technology | Responsibility | Database Ownership |
|-----------|-----------|----------------|-------------------|
| **Browser** | React/Vue.js | User-facing frontend application | N/A |
| **API Gateway** | Kong/AWS API Gateway | Rate limiting, Auth, Routing | N/A |
| **Auth Service** | Java (Spring Boot) | Authentication, JWT tokens | Auth DB (users) |
| **Wallet Service** | Java (Spring Boot) | Manage fiat/crypto wallets | Wallet DB (wallets, wallet_transactions) |
| **Bonus Service** | Java (Spring Boot) | Bonus accounts, wager tracking | Bonus DB (bonus_accounts, wager_progress, campaigns) |
| **User Service** | Java (Spring Boot) | User preferences and settings | User DB (user_profiles, preferences) |
| **Game Service** | Java (Spring Boot) | Game Provider integration | Game DB (game_rounds, game_sessions) |
| **Transaction Service** | Java (Spring Boot) | Saga orchestration, idempotency | Transaction DB (saga_instances, saga_events, idempotency_keys) |
| **Payment Service** | Java (Spring Boot) | Payment provider integration | Payment DB (payment_transactions) |
| **Redis** | Redis 7+ | Service-owned caches (namespaced: wallet:*, bonus:*, game:*) | N/A |
| **PostgreSQL** | PostgreSQL 15+ | Per-service databases (no shared tables) | Per-service isolation |
| **Kafka** | Kafka 3.5+ | Event bus (payment-events, wallet-events, bonus-events, game-events, saga-events) | N/A |
| **Game Provider** | External API | Third-party game provider | External |

**Key Architecture Principles:**
- ✅ **Database Per Service**: Each service owns its own database tables
- ✅ **Event-Driven**: Services communicate via Kafka events (async)
- ✅ **Saga Pattern**: Multi-service transactions coordinated via choreography
- ✅ **Transactional Outbox**: Reliable event publishing (outbox_events table per service)
- ✅ **Eventual Consistency**: Accept 1-2 second data consistency delay
- ✅ **Idempotency**: All operations are idempotent (deduplication via Redis + DB)

---

## Table of Contents

1. [User Login & Game Launch Flow](#1-user-login--game-launch-flow)
   - [1.1 Complete Flow Diagram](#11-complete-flow-diagram)
   - [1.2 Step-by-Step Explanation](#12-step-by-step-explanation)

2. [First Deposit & Bonus Activation Flow](#2-first-deposit--bonus-activation-flow)
   - [2.1 Complete Deposit Flow Diagram](#21-complete-deposit-flow-diagram)
   - [2.2 Step-by-Step Explanation](#22-step-by-step-explanation)
   - [2.3 Database State After Deposit](#23-database-state-after-deposit)

3. [Bet Flow - Phase 1 (Freeze Money)](#3-bet-flow---phase-1-freeze-money)
   - [3.1 Bet Placement Diagram](#31-bet-placement-diagram)
   - [3.2 Step-by-Step Explanation](#32-step-by-step-explanation)
   - [3.3 Win Flow - Phase 1](#33-win-flow---phase-1)
   - [3.4 Step-by-Step Explanation](#34-step-by-step-explanation)
   - [3.5 Database State After Phase 1](#35-database-state-after-phase-1)

4. [Bet Flow - Phase 2 (Bonus Money)](#4-bet-flow---phase-2-bonus-money)
   - [4.1 Phase Transition Flow Diagram](#41-phase-transition-flow-diagram)
   - [4.2 Step-by-Step Explanation](#42-step-by-step-explanation)
   - [4.3 Regular Bet in Phase 2 Diagram](#43-regular-bet-in-phase-2-diagram)
   - [4.4 Step-by-Step Explanation](#44-step-by-step-explanation)
   - [4.5 Win Flow - Phase 2 Diagram](#45-win-flow---phase-2-diagram)
   - [4.6 Step-by-Step Explanation](#46-step-by-step-explanation)
   - [4.7 Database State After Phase 2](#47-database-state-after-phase-2)
   - [4.8 Phase Comparison Table](#48-phase-comparison-table)

5. [Cancel Round Flow - Handle Errors and Refunds](#5-cancel-round-flow---handle-errors-and-refunds)
   - [5.1 Business Rules](#51-business-rules)
   - [5.2 Cancel Round - Phase Transition with Reset](#52-cancel-round---phase-transition-with-reset)
   - [5.3 Step-by-Step Explanation](#53-step-by-step-explanation)
   - [5.4 Cancel Round - Phase 1 (No Reset)](#54-cancel-round---phase-1-no-reset)
   - [5.5 Cancel Round - Phase 2 (No Reset)](#55-cancel-round---phase-2-no-reset)
   - [5.6 Phase Reset Logic](#56-phase-reset-logic)
   - [5.7 Database State Examples](#57-database-state-examples)

6. [Bonus Payout Flow - Convert Bonus After Wager Completion](#6-bonus-payout-flow---convert-bonus-after-wager-completion)
   - [6.1 Overview and Business Rules](#61-overview-and-business-rules)
   - [6.2 Wager Tracking](#62-wager-tracking)
   - [6.3 Complete Bonus Payout Flow](#63-complete-bonus-payout-flow)
   - [6.4 Payout Calculation Examples](#64-payout-calculation-examples)
   - [6.5 Database State Before & After Payout](#65-database-state-before--after-payout)
---

## Architecture Patterns Used

### Saga Pattern for Distributed Transactions

Since each microservice owns its own database, multi-service operations are coordinated using the **Saga Pattern** with **choreography** (event-driven). Key flows using sagas:

**1. Deposit + Bonus Activation Saga:**
```
Payment Service → DepositCompleted event → Kafka
  ↓
Wallet Service → Subscribes → Credits wallet → WalletCredited event
  ↓
Bonus Service → Subscribes to both → Activates bonus → BonusActivated event
  ↓
Transaction Service → Records saga completion
```

**2. Bet Placement Saga:**
```
Game Service → BetPlaced event → Kafka
  ↓
Bonus Service → Debits bonus account → BonusDebited + WagerUpdated events
  ↓
Transaction Service → Records bet transaction
```

**3. Bonus Payout Saga:**
```
Bonus Service → Wager complete → BonusPayoutTriggered event
  ↓
Bonus Service → Debits bonus account → BonusDebited event
  ↓
Wallet Service → Credits real wallet → WalletCredited event
  ↓
Bonus Service → Marks bonus COMPLETED → BonusCompleted event
```

### Transactional Outbox Pattern

Each service uses the **Transactional Outbox Pattern** to ensure reliable event publishing:

```typescript
// Within same database transaction:
BEGIN TRANSACTION
  -- 1. Business logic (e.g., credit wallet)
  UPDATE wallets SET balance = balance + 100 WHERE user_id = '123';

  -- 2. Insert event into outbox (same transaction)
  INSERT INTO outbox_events (event_type, payload)
  VALUES ('WalletCredited', '{"userId":"123","amount":100}');
COMMIT

// Separate process (Outbox Poller):
// Reads outbox_events, publishes to Kafka, marks as published
```

**Benefits:**
- Events stored atomically with business data
- At-least-once delivery guarantee
- Events survive service crashes
- Idempotent event consumers (using event IDs)

### Service Database Ownership

| Service | Owns Tables | Event Publishing | Event Subscriptions |
|---------|------------|------------------|-------------------|
| **Payment Service** | payment_transactions, outbox_events | DepositCompleted, WithdrawalProcessed | - |
| **Wallet Service** | wallets, wallet_transactions, outbox_events | WalletCredited, WalletDebited | DepositCompleted, BonusPayoutCompleted |
| **Bonus Service** | bonus_accounts, wager_progress, campaigns, outbox_events | BonusActivated, WagerUpdated, BonusPaidOut | DepositCompleted, BetPlaced, BetWon |
| **Game Service** | game_rounds, game_sessions, outbox_events | GameRoundStarted, GameRoundCompleted | WalletDebited, BonusActivated |
| **Transaction Service** | **transactions**, saga_instances, saga_events, idempotency_keys, outbox_events | SagaStarted, SagaCompleted, SagaFailed | All events (WalletCredited, BonusActivated, BonusDebited, BonusPaidOut) |

### Event-Driven Communication

All inter-service communication happens via **Kafka events** (async):

**Kafka Topics:**
- `payment-events` (DepositCompleted, WithdrawalProcessed)
- `wallet-events` (WalletCredited, WalletDebited)
- `bonus-events` (BonusActivated, WagerUpdated, BonusPaidOut)
- `game-events` (GameRoundStarted, GameRoundCompleted, GameRoundCancelled)
- `saga-events` (SagaStarted, SagaCompleted, SagaFailed)

**Idempotency:**
- Event consumers check `redis.get('event:processed:{eventId}')` before processing
- Duplicate events are skipped safely
- 24-hour TTL on processed event IDs

### Service-Owned Caches

Each service manages its own Redis cache namespace:

- **Wallet Service**: `wallet:{userId}`, `wallet:balance:{userId}`
- **Bonus Service**: `bonus:{userId}`, `bonus:wager:{userId}`
- **Game Service**: `game:session:{sessionId}`, `game:round:{roundId}`
- **Transaction Service**: `saga:{sagaId}`, `idem:{key}`

No shared cache keys across services.

---

## 1. User Login & Game Launch Flow

This section describes the complete user journey from authentication through game initialization, including wallet selection and balance display.

### 1.1 Complete Flow Diagram

```mermaid
sequenceDiagram
    participant Browser as 🌐 Browser
    participant APIGateway as 🚪 API Gateway
    participant AuthSvc as 🔐 Auth Service
    participant WalletSvc as 💰 Wallet Service
    participant BonusSvc as 🎁 Bonus Service
    participant UserSvc as 👤 User Service
    participant GameSvc as 🎮 Game Service
    participant Redis as 📦 Redis Cache
    participant DB as 🗄️ PostgreSQL
    participant GameProvider as 🎰 Game Provider

    %% STEP 1: LOGIN
    rect rgb(255, 240, 240)
        Note over Browser,DB: STEP 1: USER LOGIN
        Browser->>+APIGateway: POST /api/v1/auth/login<br/>{email, password}
        APIGateway->>+AuthSvc: Forward request
        AuthSvc->>+DB: SELECT * FROM users<br/>WHERE email = ?
        DB-->>-AuthSvc: User record
        AuthSvc->>AuthSvc: bcrypt.compare(password)
        AuthSvc->>AuthSvc: Generate JWT tokens
        AuthSvc->>+DB: INSERT INTO user_sessions
        DB-->>-AuthSvc: Session saved
        AuthSvc->>+DB: UPDATE users<br/>SET last_login_at = NOW()
        DB-->>-AuthSvc: Updated
        AuthSvc-->>-APIGateway: {accessToken, refreshToken, user}
        APIGateway-->>-Browser: 200 OK + tokens
        Browser->>Browser: localStorage.setItem('accessToken')
    end

    %% STEP 2: LOAD WALLETS
    rect rgb(240, 255, 240)
        Note over Browser,DB: STEP 2: LOAD WALLETS
        Browser->>+APIGateway: GET /api/v1/wallets<br/>Authorization: Bearer token
        APIGateway->>APIGateway: Verify JWT
        APIGateway->>+WalletSvc: Forward request
        WalletSvc->>+Redis: GET wallets:userId
        Redis-->>-WalletSvc: Cache miss (null)
        WalletSvc->>+DB: SELECT * FROM wallets<br/>WHERE user_id = ?
        DB-->>-WalletSvc: [fiat_wallet, crypto_wallet]
        WalletSvc->>+Redis: SETEX wallets:userId (TTL: 300s)
        Redis-->>-WalletSvc: OK
        WalletSvc-->>-APIGateway: [{id, wallet_type, currency, balance}]
        APIGateway-->>-Browser: 200 OK + wallets array
    end

    %% STEP 3: LOAD BONUS ACCOUNT
    rect rgb(240, 240, 255)
        Note over Browser,DB: STEP 3: LOAD BONUS ACCOUNT
        Browser->>+APIGateway: GET /api/v1/bonus/account<br/>Authorization: Bearer token
        APIGateway->>+BonusSvc: Forward request
        BonusSvc->>+Redis: GET bonus:userId
        Redis-->>-BonusSvc: Cache miss (null)
        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>JOIN wager_progress<br/>WHERE user_id = ? AND status = 'active'
        DB-->>-BonusSvc: {freeze_money: 100, bonus_money: 100, ...}
        BonusSvc->>+Redis: SETEX bonus:userId (TTL: 300s)
        Redis-->>-BonusSvc: OK
        BonusSvc-->>-APIGateway: Bonus account data
        APIGateway-->>-Browser: 200 OK + bonus account
    end

    %% STEP 4: USER SELECTS WALLET
    rect rgb(255, 255, 240)
        Note over Browser,DB: STEP 4: SELECT WALLET
        Browser->>Browser: User clicks "Bonus Balance"
        Browser->>+APIGateway: POST /api/v1/user/wallet-selection<br/>{walletType: 'bonus', walletId: 'xxx'}
        APIGateway->>+UserSvc: Forward request
        UserSvc->>+Redis: SETEX player:userId:active_wallet<br/>{type: 'bonus', walletId, currency}
        Redis-->>-UserSvc: OK
        UserSvc->>+DB: INSERT INTO user_preferences<br/>ON CONFLICT UPDATE
        DB-->>-UserSvc: Saved
        UserSvc-->>-APIGateway: {success: true}
        APIGateway-->>-Browser: 200 OK
        Browser->>Browser: Update UI - highlight selected wallet
    end

    %% STEP 5: LAUNCH GAME
    rect rgb(255, 240, 255)
        Note over Browser,GameProvider: STEP 5: LAUNCH GAME
        Browser->>Browser: User clicks "Play"
        Browser->>+APIGateway: POST /api/v1/games/launch<br/>{gameId, walletType: 'bonus', currency}
        APIGateway->>+GameSvc: Forward request
        GameSvc->>+DB: INSERT INTO game_sessions<br/>(id, user_id, game_id, wallet_type, currency)
        DB-->>-GameSvc: Session created
        GameSvc->>GameSvc: Generate JWT for Game Provider<br/>Sign with shared secret
        GameSvc-->>-APIGateway: {gameUrl: 'https://provider.com/play?token=xxx', sessionId}
        APIGateway-->>-Browser: 200 OK + game URL
        Browser->>Browser: Open iframe with gameUrl
    end

    %% STEP 6: GAME LOADS AND REQUESTS BALANCE
    rect rgb(240, 255, 255)
        Note over Browser,GameProvider: STEP 6: GAME LOADS
        Browser->>+GameProvider: Load game in iframe
        GameProvider->>GameProvider: Parse JWT token from URL
        GameProvider->>+APIGateway: POST /api/game/balance<br/>{playerId, sessionId}<br/>Authorization: API Key
        APIGateway->>APIGateway: Verify API Key
        APIGateway->>+GameSvc: Forward to Game Integration Service
        GameSvc->>+Redis: GET player:userId:active_wallet
        Redis-->>-GameSvc: {type: 'bonus', walletId, currency}

        alt Wallet Type = BONUS
            GameSvc->>+BonusSvc: getBalance(userId)
            BonusSvc->>+Redis: GET bonus:userId
            Redis-->>-BonusSvc: {freeze_money: 100, bonus_money: 100}
            BonusSvc->>BonusSvc: Calculate total: 100 + 100 = 200
            BonusSvc-->>-GameSvc: balance = 200
        else Wallet Type = REAL
            GameSvc->>+WalletSvc: getBalance(userId, walletId)
            WalletSvc->>+Redis: GET wallets:userId
            Redis-->>-WalletSvc: {balance: 150}
            WalletSvc-->>-GameSvc: balance = 150
        end

        GameSvc-->>-APIGateway: {balance: 200, currency: 'USDT'}
        APIGateway-->>-GameProvider: 200 OK + balance
        GameProvider->>GameProvider: Display balance in game UI
        GameProvider-->>-Browser: Game ready to play
    end

    %% STEP 7: USER IS READY TO BET
    rect rgb(255, 250, 240)
        Note over Browser,GameProvider: STEP 7: READY TO PLAY
        Browser->>GameProvider: User sees game interface<br/>Balance: 200 USDT displayed
        GameProvider->>GameProvider: Game ready for bets
        Note over GameProvider: Waiting for user actions<br/>(bet, spin, play)
    end
```

### 1.2 Step-by-Step Explanation

#### Step 1: User Login

**Purpose:** Authenticate the user and issue JWT tokens for subsequent API calls.

**Process:**
1. User enters email and password in the browser
2. API Gateway receives the login request and forwards to Auth Service
3. Auth Service queries the database to find the user by email
4. Password is verified using bcrypt comparison
5. Two JWT tokens are generated:
   - **Access Token:** Short-lived (15 minutes), used for API authentication
   - **Refresh Token:** Long-lived (7 days), used to obtain new access tokens
6. Session record is created in the database for audit purposes
7. User's `last_login_at` timestamp is updated
8. Tokens and user information are returned to the browser
9. Browser stores the access token in localStorage for future requests

**Security Measures:**
- Passwords hashed with bcrypt (cost factor 12)
- Rate limiting: 10 login attempts per 15 minutes per IP
- JWT signed with HS256 or RS256
- Refresh tokens can be revoked via database

---

#### Step 2: Load Wallets

**Purpose:** Retrieve all active wallets (fiat and crypto) for the user.

**Process:**
1. Browser sends authenticated request with JWT token
2. API Gateway verifies JWT signature and expiration
3. Wallet Service first checks Redis cache for `wallets:userId`
4. On cache miss, queries PostgreSQL for all user wallets
5. Results stored in Redis with 5-minute TTL
6. Wallet array returned to browser containing:
   - Wallet ID
   - Type (fiat/crypto)
   - Currency (USD/USDT)
   - Current balance
   - Last updated timestamp

**Performance Optimization:**
- Redis caching reduces database load by >95%
- Cache automatically invalidated on balance changes
- Response time: <10ms (cache hit), <100ms (cache miss)

---

#### Step 3: Load Bonus Account

**Purpose:** Retrieve active bonus account information if it exists.

**Process:**
1. Browser requests bonus account data
2. Bonus Service checks Redis cache
3. On cache miss, queries PostgreSQL with JOIN to `wager_progress` table
4. Returns bonus account details:
   - **freeze_money:** Player's deposited funds in bonus account
   - **bonus_money:** Casino's gift funds
   - **wager_requirement:** Total bets needed to unlock bonus
   - **current_phase:** 1 or 2 (determines deduction logic)
   - **wager_progress:** Current progress toward requirement
5. Results cached in Redis with 5-minute TTL

**Business Rules:**
- User can have only ONE active bonus at a time
- Returns `null` if no active bonus exists
- Status must be 'active' (not 'completed' or 'cancelled')

---

#### Step 4: Select Wallet

**Purpose:** Store the user's wallet selection for subsequent game operations.

**Process:**
1. User clicks on desired wallet (e.g., "Bonus Balance")
2. Browser sends wallet selection request
3. User Service stores selection in two locations:
   - **Redis:** Fast access, key = `player:userId:active_wallet`, TTL = 1 hour
   - **PostgreSQL:** Persistent storage in `user_preferences` table
4. Selection includes:
   - Wallet type (real/bonus)
   - Wallet ID
   - Currency (USD/USDT)
5. Browser updates UI to highlight selected wallet

**Why Redis?**
- Bet operations require fast access to wallet info
- Avoids database JOINs on every bet (critical path optimization)
- TTL auto-expires inactive selections

---

#### Step 5: Launch Game

**Purpose:** Create game session and obtain Game Provider URL with authentication token.

**Process:**
1. User clicks "Play" button on game thumbnail
2. Browser sends game launch request with:
   - Game ID
   - Selected wallet type
   - Currency
3. Game Service creates session record in `game_sessions` table
4. Generates JWT token specifically for Game Provider containing:
   - Session ID
   - User ID
   - Game ID
   - Wallet type
   - Currency
   - Expiration (2 hours)
5. Token signed with shared secret (known to Casino and Game Provider)
6. Game URL constructed: `https://provider.com/play?token=<jwt>`
7. Browser opens game in iframe

**Security:**
- JWT prevents session hijacking
- Shared secret ensures only authorized parties can decode token
- 2-hour expiration limits token lifetime
- Session ID enables audit trail

---

#### Step 6: Game Loads and Requests Balance

**Purpose:** Game Provider fetches player balance to display in game UI.

**Process:**
1. Game loads in iframe, extracts JWT from URL
2. Game Provider calls Casino API: `POST /api/game/balance`
3. API Gateway verifies Game Provider's API key
4. Game Service retrieves active wallet selection from Redis
5. **If Bonus Wallet:**
   - Bonus Service calculates total: `freeze_money + bonus_money`
   - Returns single aggregated balance (200 USDT)
   - Game Provider does NOT see freeze/bonus breakdown
6. **If Real Wallet:**
   - Wallet Service returns wallet balance from cache or DB
7. Balance and currency returned to Game Provider
8. Game displays balance in UI

**Critical Design Decision:**
- Game Provider is unaware of bonus account structure
- All freeze/bonus distribution logic is Casino's responsibility
- Game only sees single balance number

---

#### Step 7: Ready to Play

**System State:**
- ✅ User authenticated
- ✅ Wallets loaded and displayed
- ✅ Bonus account loaded (if active)
- ✅ Wallet selected (bonus with 200 USDT)
- ✅ Game loaded in iframe
- ✅ Balance displayed (200 USDT)
- ✅ Game ready to accept bets

---

## 2. First Deposit & Bonus Activation Flow

This section describes how a user makes their first deposit and how the bonus is automatically activated using the **Deposit + Bonus Activation Saga**.

**Architecture Note:** This flow uses the **Saga Pattern** with event-driven choreography:
1. **Payment Service** completes deposit → publishes `DepositCompleted` event to Kafka
2. **Wallet Service** subscribes to event → credits wallet → publishes `WalletCredited` event (via Transactional Outbox)
3. **Bonus Service** subscribes to both events → activates bonus → publishes `BonusActivated` event (via Transactional Outbox)
4. **Transaction Service** tracks saga state (records each step completion)

Each service operates within its own database transaction. Events are stored in `outbox_events` table atomically with business data, then published to Kafka by an Outbox Poller process. This ensures eventual consistency across services within 1-2 seconds.

### 2.1 Complete Deposit Flow Diagram

```mermaid
sequenceDiagram
    participant User as 👤 User
    participant Browser as 🌐 Browser
    participant APIGateway as 🚪 API Gateway
    participant PaymentSvc as 💳 Payment Service
    participant PaymentProvider as 🏦 Payment Provider
    participant WalletSvc as 💰 Wallet Service
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant NotificationSvc as 📧 Notification Service
    participant Redis as 📦 Redis
    participant DB as 🗄️ PostgreSQL (per-service)
    participant Kafka as 📨 Kafka

%% STEP 1: INITIATE DEPOSIT
    rect rgb(255, 245, 235)
        Note over User,DB: STEP 1: USER INITIATES DEPOSIT
        User->>Browser: Clicks "Deposit" button
        Browser->>Browser: Shows deposit form<br/>(amount, payment method)
        User->>Browser: Enters: \$100, Credit Card
        Browser->>+APIGateway: POST /api/v1/deposits/initiate<br/>{amount: 100, currency: "USD", method: "card"}
        APIGateway->>APIGateway: Verify JWT token
        APIGateway->>+PaymentSvc: Forward request

        PaymentSvc->>+DB: Check user eligibility<br/>SELECT COUNT(*) FROM payment_transactions<br/>WHERE user_id = ? AND status = 'completed'
        DB-->>-PaymentSvc: count = 0 (first deposit)

        PaymentSvc->>+DB: Check active bonus campaigns<br/>SELECT * FROM bonus_campaigns<br/>WHERE bonus_type = 'first_deposit'<br/>AND is_active = true
        DB-->>-PaymentSvc: Campaign found (100% match)

        PaymentSvc->>+DB: CREATE payment transaction<br/>INSERT INTO payment_transactions<br/>(user_id, amount, currency, status)
        DB-->>-PaymentSvc: tx_id created

        PaymentSvc->>PaymentSvc: Calculate bonus preview<br/>bonus = min(100, 500) = \$100

        PaymentSvc-->>-APIGateway: {transactionId, depositAmount: 100,<br/>bonusAmount: 100, totalCredit: 200}
        APIGateway-->>-Browser: 200 OK + preview
        Browser->>User: Shows: "Deposit \$100, Get \$100 bonus!"
    end

%% STEP 2: REDIRECT TO PAYMENT
    rect rgb(235, 245, 255)
        Note over User,PaymentProvider: STEP 2: PAYMENT PROCESSING
        User->>Browser: Confirms deposit
        Browser->>+APIGateway: POST /api/v1/deposits/{txId}/confirm
        APIGateway->>+PaymentSvc: Forward confirmation

        PaymentSvc->>+PaymentProvider: POST /v1/payments/create<br/>{amount: 100, currency: "USD",<br/>callbackUrl: "casino.com/callback"}
        PaymentProvider-->>-PaymentSvc: {paymentUrl, providerTxId}

        PaymentSvc->>+DB: UPDATE payment_transactions<br/>SET provider_transaction_id = ?<br/>status = 'processing'
        DB-->>-PaymentSvc: Updated

        PaymentSvc-->>-APIGateway: {paymentUrl}
        APIGateway-->>-Browser: 200 OK + redirect URL

        Browser->>Browser: Redirect to Payment Provider
        Browser->>+PaymentProvider: Open payment page
        User->>PaymentProvider: Enters card details
        PaymentProvider->>PaymentProvider: Process payment
        PaymentProvider-->>-Browser: Payment successful
        Browser->>Browser: Redirect back to casino
    end

%% STEP 3: PAYMENT CALLBACK
    rect rgb(245, 255, 245)
        Note over PaymentProvider,DB: STEP 3: PAYMENT CONFIRMATION
        PaymentProvider->>+APIGateway: POST /api/v1/payments/callback<br/>{providerTxId, status: "success",<br/>amount: 100}
        APIGateway->>APIGateway: Verify webhook signature
        APIGateway->>+PaymentSvc: Forward callback

        PaymentSvc->>+DB: BEGIN TRANSACTION
        DB-->>-PaymentSvc: TX started

        PaymentSvc->>+DB: SELECT * FROM payment_transactions<br/>WHERE provider_transaction_id = ?<br/>FOR UPDATE
        DB-->>-PaymentSvc: Transaction record

        PaymentSvc->>PaymentSvc: Validate:<br/>- Amount matches<br/>- Status is 'processing'<br/>- Not already completed

        PaymentSvc->>+DB: UPDATE payment_transactions<br/>SET status = 'completed',<br/>completed_at = NOW()
        DB-->>-PaymentSvc: Updated
    end

%% STEP 4: PUBLISH DEPOSIT EVENT
    rect rgb(255, 250, 240)
        Note over PaymentSvc,Kafka: STEP 4: PUBLISH DEPOSIT EVENT (SAGA START)
        PaymentSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'DepositCompleted',<br/>payload: {userId, amount, currency})
        DB-->>-PaymentSvc: Event stored

        PaymentSvc->>+DB: COMMIT TRANSACTION
        DB-->>-PaymentSvc: Committed

        PaymentSvc-->>-APIGateway: {success: true}
        APIGateway-->>-PaymentProvider: 200 OK

        Note over PaymentSvc,Kafka: Outbox Poller Process
        PaymentSvc->>+Kafka: Publish: DepositCompleted<br/>Topic: payment-events<br/>{userId, amount: 100, currency: 'USD',<br/>paymentId}
        Kafka-->>-PaymentSvc: Published
    end

%% STEP 5: CREDIT WALLET
    rect rgb(255, 240, 255)
        Note over Kafka,WalletSvc: STEP 5: WALLET SERVICE CONSUMES EVENT
        Kafka->>+WalletSvc: Consume: DepositCompleted<br/>from payment-events

        WalletSvc->>+DB: BEGIN TRANSACTION (Wallet DB)
        DB-->>-WalletSvc: TX started

        WalletSvc->>+DB: SELECT * FROM wallets<br/>WHERE user_id = ? AND currency = 'USD'<br/>FOR UPDATE
        DB-->>-WalletSvc: Wallet record

        WalletSvc->>+DB: UPDATE wallets<br/>SET balance = balance + 100
        DB-->>-WalletSvc: Updated

        WalletSvc->>+DB: INSERT INTO wallet_transactions<br/>(type: 'deposit', amount: 100, reference_id)
        DB-->>-WalletSvc: Transaction created

        WalletSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'WalletCredited',<br/>payload: {userId, amount, walletId})
        DB-->>-WalletSvc: Event stored

        WalletSvc->>+DB: COMMIT TRANSACTION
        DB-->>-WalletSvc: Committed

        WalletSvc->>+Redis: DEL wallets:userId
        Redis-->>-WalletSvc: Cache invalidated

        WalletSvc->>+Kafka: Publish: WalletCredited<br/>Topic: wallet-events<br/>{userId, amount: 100, walletId}
        Kafka-->>-WalletSvc: Published
    end

%% STEP 5.5: TRANSACTION SERVICE CREATES DEPOSIT
    rect rgb(250, 245, 255)
        Note over Kafka,TransactionSvc: STEP 5.5: CREATE DEPOSIT TRANSACTION
        Kafka->>+TransactionSvc: Consume: WalletCredited<br/>from wallet-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'Deposit',<br/>amount: 100,<br/>user_id, wallet_id,<br/>status: 'completed')
        DB-->>-TransactionSvc: Deposit transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed
    end

%% STEP 6: BONUS ACTIVATION
    rect rgb(240, 255, 240)
        Note over Kafka,BonusSvc: STEP 6: BONUS SERVICE CONSUMES EVENT
        Kafka->>+BonusSvc: Consume: WalletCredited<br/>from wallet-events

        BonusSvc->>+DB: BEGIN TRANSACTION (Bonus DB)
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: Check existing bonus<br/>SELECT * FROM bonus_accounts<br/>WHERE user_id = ? AND status = 'active'
        DB-->>-BonusSvc: No active bonus

        BonusSvc->>BonusSvc: Check bonus eligibility<br/>(first deposit, campaign active)

        BonusSvc->>BonusSvc: Calculate:<br/>bonusAmount = min(100 * 1.0, 500) = 100<br/>wagerReq = (100 + 100) * 1 = 200

        BonusSvc->>+DB: INSERT INTO bonus_accounts<br/>(freeze_money: 100, bonus_money: 100,<br/>wager_requirement: 200, phase: 1)
        DB-->>-BonusSvc: Bonus account created

        BonusSvc->>+DB: INSERT INTO wager_progress<br/>(requirement: 200, total_wagered: 0)
        DB-->>-BonusSvc: Wager tracking created

        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusActivated',<br/>payload: {userId, bonusAccountId, amount})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        BonusSvc->>+Kafka: Publish: BonusActivated<br/>Topic: bonus-events<br/>{userId, bonusAccountId, amount: 100}
        Kafka-->>-BonusSvc: Published
    end

%% STEP 6.5: TRANSACTION SERVICE CREATES BONUSACCRUAL
    rect rgb(255, 245, 250)
        Note over Kafka,TransactionSvc: STEP 6.5: CREATE BONUSACCRUAL TRANSACTION
        Kafka->>+TransactionSvc: Consume: BonusActivated<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'BonusAccrual',<br/>amount: 100,<br/>user_id, bonus_account_id,<br/>status: 'completed')
        DB-->>-TransactionSvc: BonusAccrual transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed
    end

%% STEP 7: NOTIFICATIONS
    rect rgb(245, 245, 255)
        Note over Kafka,NotificationSvc: STEP 7: NOTIFICATION SERVICE
        Kafka->>+NotificationSvc: Consume: BonusActivated<br/>from bonus-events

        NotificationSvc->>NotificationSvc: Send email:<br/>"Deposit successful! \$100 bonus activated"
        NotificationSvc->>NotificationSvc: Send push notification
        NotificationSvc->>NotificationSvc: Send WebSocket event

        NotificationSvc-->>-Kafka: Event processed
    end

%% STEP 8: SAGA TRACKING
    rect rgb(255, 250, 245)
        Note over Kafka,TransactionSvc: STEP 8: SAGA COMPLETION TRACKING
        Kafka->>+TransactionSvc: Consume all events<br/>(DepositCompleted, WalletCredited,<br/>BonusActivated)

        TransactionSvc->>+DB: UPDATE saga_instances<br/>SET status = 'completed',<br/>completed_at = NOW()
        DB-->>-TransactionSvc: Saga completed

        TransactionSvc-->>-Kafka: Acknowledged
    end

%% STEP 7: USER SEES RESULT
    rect rgb(245, 245, 255)
        Note over User,Browser: STEP 7: USER NOTIFICATION
        Browser->>+APIGateway: GET /api/v1/bonus/account<br/>(polling or WebSocket)
        APIGateway->>+BonusSvc: getActiveBonus(userId)
        BonusSvc->>+Redis: GET bonus:userId
        Redis-->>-BonusSvc: Cache miss
        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ?
        DB-->>-BonusSvc: Bonus account data
        BonusSvc-->>-APIGateway: {freeze: 100, bonus: 100, total: 200}
        APIGateway-->>-Browser: Bonus data

        Browser->>User: Shows notification:<br/>"🎉 \$100 deposited + \$100 bonus!<br/>Total: \$200 to play with"
    end
```

### 2.2 Step-by-Step Explanation

#### Step 1: User Initiates Deposit

**Purpose:** Begin deposit process and check bonus eligibility.

**Process:**
1. User clicks "Deposit" button in the casino interface
2. Deposit form displays with fields for amount and payment method
3. User enters \$100 and selects "Credit Card"
4. Browser sends deposit initiation request
5. Payment Service checks if this is user's first deposit:
   - Queries `payment_transactions` table
   - If count = 0, user is eligible for first deposit bonus
6. Service checks for active bonus campaigns:
   - Queries `bonus_campaigns` table
   - Finds "First Deposit Bonus" (100% match, max \$500)
7. Payment transaction record created with status 'pending'
8. Bonus preview calculated:
   - Deposit: \$100
   - Bonus: min(\\$100 × 100%, \\$500) = \\$100
   - Total credit: \$200
9. Preview returned to user: "Deposit \\$100, get \\$100 bonus!"

**Business Rules:**
- First deposit bonus is 100% match
- Maximum bonus: \$500
- Only available on first completed deposit
- Wager requirement: 1x (deposit + bonus)

---

#### Step 2: Payment Processing

**Purpose:** Redirect user to Payment Provider for secure payment processing.

**Process:**
1. User confirms deposit intent
2. Browser sends confirmation request
3. Payment Service calls Payment Provider API:
   - Amount: \$100
   - Currency: USD
   - Callback URL for webhook notification
4. Payment Provider returns:
   - Secure payment page URL
   - Provider transaction ID
5. Payment Service updates transaction:
   - Stores provider transaction ID
   - Sets status to 'processing'
6. Browser redirects to Payment Provider page
7. User enters credit card details on secure Payment Provider page
8. Payment Provider processes payment
9. On success, user redirected back to casino

**Security:**
- Casino never handles credit card details (PCI DSS compliance)
- Payment processing happens on Payment Provider's secure page
- Callback URL verified with signature to prevent fraud

---

#### Step 3: Payment Confirmation

**Purpose:** Receive and validate payment success notification.

**Process:**
1. Payment Provider sends webhook callback to Casino API
2. API Gateway verifies webhook signature (prevents fake callbacks)
3. Payment Service starts database transaction
4. Queries payment transaction by provider transaction ID with row lock
5. Validates callback:
   - Amount matches original request
   - Current status is 'processing' (not already completed)
   - Transaction exists
6. Updates transaction status to 'completed'
7. Records completion timestamp

**Idempotency:**
- Multiple webhook callbacks handled safely
- Row-level locking prevents race conditions
- Status check prevents double-processing

---

#### Step 4: Publish Deposit Event (Saga Start)

**Purpose:** Store DepositCompleted event atomically with payment confirmation using Transactional Outbox Pattern

**Process:**
1. Payment Service inserts event into `outbox_events` table in same transaction as payment update
2. Event type: `DepositCompleted`, payload: userId, amount, currency, paymentId, campaignId
3. Transaction commits (payment status + outbox event stored atomically)
4. Success response returned to Payment Provider
5. Background Outbox Poller process reads pending events from outbox
6. Outbox Poller publishes event to Kafka topic: `payment-events`
7. Event marked as published in outbox table

**ACID Guarantees:**
- Event stored in same transaction as payment (atomic)
- If transaction fails, no event is created
- If transaction succeeds but Kafka fails, Outbox Poller retries
- At-least-once delivery guarantee

---

#### Step 5: Wallet Service Consumes Event

**Purpose:** Credit deposited funds to user's wallet in response to DepositCompleted event

**Process:**
1. **Wallet Service** Kafka consumer receives `DepositCompleted` event from `payment-events` topic
2. Idempotency check: verify event not already processed (using Redis or database)
3. Starts database transaction in Wallet DB
4. Queries user's USD wallet with row lock (`FOR UPDATE`)
5. Updates wallet balance: `balance = balance + 100`
6. Records wallet transaction (type: 'deposit', amount: \$100, reference: payment ID)
7. Inserts `WalletCredited` event into Wallet Service's `outbox_events` table
8. Transaction commits (wallet update + outbox event stored atomically)
9. Redis cache invalidated for `wallets:userId`
10. Background Outbox Poller publishes `WalletCredited` event to Kafka topic: `wallet-events`

**Event-Driven Architecture:**
- No direct service-to-service calls
- Wallet Service owns its database
- Eventual consistency (typically 1-2 seconds)
- Services loosely coupled via events

---

#### Step 6: Bonus Service Consumes Event

**Purpose:** Activate bonus account in response to WalletCredited event

**Process:**
1. **Bonus Service** Kafka consumer receives `WalletCredited` event from `wallet-events` topic
2. Checks if campaignId present (indicating bonus eligibility)
3. Idempotency check: verify event not already processed
4. Starts database transaction in Bonus DB
5. Checks no existing active bonus for user
6. Calculates bonus: amount \\$100, wager requirement \\$200
7. Creates bonus account: freeze_money \\$100, bonus_money \\$100, wager_requirement \\$200, phase 1
8. Creates wager progress: requirement \\$200, total_wagered \\$0
9. Inserts `BonusActivated` event into Bonus Service's `outbox_events` table
10. Transaction commits (bonus account + wager + outbox event stored atomically)
11. Redis cache invalidated for `bonus:userId`
12. Background Outbox Poller publishes `BonusActivated` event to Kafka topic: `bonus-events`

**Bonus Account Structure:**
- **freezeMoney:** Player's own money (can be partially refunded on cancel)
- **bonusMoney:** Casino's gift (lost on cancel)
- **Phase 1:** Bets deduct from freezeMoney first
- **Phase 2:** All bets deduct from bonusMoney (after bonusMoney touched)

---

#### Step 7: Notification Service

**Purpose:** Notify user of successful deposit and bonus activation

**Process:**
1. **Notification Service** consumes `BonusActivated` event from `bonus-events` topic
2. Sends email: "Deposit successful! \$100 bonus activated"
3. Sends push notification to mobile app
4. Sends WebSocket event to browser for real-time update
5. Events processed asynchronously (does not block deposit flow)

**Event-Driven Benefits:**
- Failed notifications don't affect deposit success
- Multiple consumers can process same event
- Easy to add new notification channels

---

#### Step 8: Saga Completion Tracking

**Purpose:** Track saga state for monitoring and debugging

**Process:**
1. **Transaction Service** consumes all saga events: DepositCompleted, WalletCredited, BonusActivated
2. Updates `saga_instances` table with completion status
3. Records timestamp of saga completion
4. Enables monitoring of saga duration and success rates
5. Provides audit trail for troubleshooting

---

#### Step 9: User Notification

**Purpose:** Display deposit and bonus confirmation to user.

**Process:**
1. Browser polls or receives WebSocket notification
2. Requests bonus account data
3. Bonus Service retrieves from database (cache miss after creation)
4. Returns bonus account:
   - freeze_money: \$100
   - bonus_money: \$100
   - total: \$200
5. Browser displays success notification:
   - "🎉 \\$100 deposited + \\$100 bonus!"
   - "Total: \$200 to play with"

**User Experience:**
- Clear indication of deposit success
- Shows total playable balance
- Explains bonus structure (optional tooltip)

---

### 2.3 Database State After Deposit

#### wallets table:
```sql
id                | user_id           | wallet_type | currency | balance
------------------|-------------------|-------------|----------|----------
wallet-uuid-1     | user-123          | fiat        | USD      | 100.00
```

#### bonus_accounts table:
```sql
id              | user_id  | currency | freeze_money | bonus_money | wager_requirement | current_phase | status
----------------|----------|----------|--------------|-------------|-------------------|---------------|--------
bonus-uuid-1    | user-123 | USD      | 100.00       | 100.00      | 200.00            | 1             | active
```

#### transactions table:
```sql
id           | user_id  | type          | amount  | wallet_id     | bonus_account_id | status
-------------|----------|---------------|---------|---------------|------------------|----------
tx-1         | user-123 | Deposit       | 100.00  | wallet-uuid-1 | NULL             | completed
tx-2         | user-123 | BonusAccrual  | 100.00  | NULL          | bonus-uuid-1     | completed
```

#### wager_progress table:
```sql
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_%
----------------|----------|------------------|-------------|---------------|------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 0.00          | 0.00
```

#### payment_transactions table:
```sql
id              | user_id  | amount | currency | provider_transaction_id | status    | completed_at
----------------|----------|--------|----------|-------------------------|-----------|------------------
payment-uuid-1  | user-123 | 100.00 | USD      | provider-tx-123         | completed | 2025-10-02 14:30:00
```

---

## 3. Bet Flow - Phase 1 (Freeze Money)

Phase 1 is the initial betting phase where all bets are deducted from freezeMoney (player's deposited funds) and all winnings are credited to freezeMoney.

**Prerequisites:** Before Phase 1 betting can begin, a bonus account must be created through the **Deposit + Bonus Activation Saga** (see Section 2). This saga executes two activation transactions:
1. **Deposit Transaction** → credits `bonus_accounts.freeze_money` (player's deposited funds)
2. **BonusAccrual Transaction** → credits `bonus_accounts.bonus_money` (casino's gift funds)

**Phase 1 Rules:**
- Bets deduct from `freezeMoney` only
- Wins credit to `freezeMoney` only
- Transaction types: `Bet`, `Win`, `CancelBet`
- Phase remains 1 while: `bet_amount <= current_freeze_money`

### 3.1 Bet Placement Diagram

```mermaid
sequenceDiagram
    participant Browser as 🌐 Browser
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant Redis as 📦 Redis Cache
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL
    participant Kafka as 📨 Kafka

    rect rgb(255, 245, 235)
        Note over Browser,DB: USER PLACES BET (Phase 1)
        Browser->>GameProvider: User clicks "Spin"
        GameProvider->>+APIGateway: POST /api/game/bet<br/>{playerId, amount: 50, roundId: "round_1010"}
        APIGateway->>APIGateway: Verify API Key
        APIGateway->>APIGateway: Rate limit check (10 bets/sec)
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+Redis: GET player:userId:active_wallet
        Redis-->>-GameSvc: {type: "bonus", walletId, currency: "USD"}

        GameSvc->>+DB: SELECT * FROM game_rounds<br/>WHERE round_id = 'round_1010'
        DB-->>-GameSvc: No existing round (idempotency check)

        GameSvc->>+DB: BEGIN TRANSACTION (Game DB)
        DB-->>-GameSvc: TX started

        GameSvc->>+DB: INSERT INTO game_rounds<br/>(round_id: 'round_1010', user_id,<br/>game_id, bet_amount: 50,<br/>status: 'pending')
        DB-->>-GameSvc: Round created

        Note over GameSvc,Kafka: Transactional Outbox Pattern
        GameSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BetPlaced',<br/>payload: {userId, amount, roundId, gameId})
        DB-->>-GameSvc: Event stored

        GameSvc->>+DB: COMMIT TRANSACTION
        DB-->>-GameSvc: Committed

        GameSvc-->>-APIGateway: {success: true, pending: true,<br/>message: "Bet processing"}
        APIGateway-->>-GameProvider: 202 Accepted
        GameProvider->>Browser: Show "Processing..."

        Note over GameSvc,Kafka: Outbox Poller publishes event
        GameSvc->>+Kafka: Publish: BetPlaced<br/>Topic: game-events<br/>{userId, amount: 50, roundId, gameId}
        Kafka-->>-GameSvc: Published
    end

    rect rgb(240, 255, 240)
        Note over Kafka,BonusSvc: BONUS SERVICE CONSUMES BET EVENT (SAGA STEP 1)
        Kafka->>+BonusSvc: Consume: BetPlaced<br/>from game-events

        BonusSvc->>+DB: BEGIN TRANSACTION (Bonus DB)<br/>ISOLATION LEVEL SERIALIZABLE
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ? AND status = 'active'<br/>FOR UPDATE
        DB-->>-BonusSvc: {freeze: 120, bonus: 100,<br/>phase: 1, expires_at: ...}

        BonusSvc->>BonusSvc: Check expiration ✓<br/>Validate funds: 50 <= 220 ✓

        BonusSvc->>BonusSvc: calculateDeduction()<br/>betAmount: 50<br/>freezeMoney: 120<br/>→ Result: freeze: 50, bonus: 0<br/>→ Phase: Stay in 1

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET freeze_money = 70,<br/>updated_at = NOW()<br/>WHERE id = ?
        DB-->>-BonusSvc: Updated

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET total_wagered = total_wagered + 50,<br/>last_bet_at = NOW()
        DB-->>-BonusSvc: Wager updated: 80/200 (40%)

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusDebited',<br/>payload: {userId, amount, txId, balance})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed successfully

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        Note over BonusSvc,Kafka: Outbox Poller publishes event
        BonusSvc->>+Kafka: Publish: BonusDebited<br/>Topic: bonus-events<br/>{userId, amount: 50, phase: 1,<br/>freezeAmount: 50, bonusAmount: 0,<br/>roundId, gameId, balanceBefore: 220, balanceAfter: 170}
        Kafka-->>-BonusSvc: Published
    end

    rect rgb(250, 240, 255)
        Note over Kafka,TransactionSvc: TRANSACTION SERVICE CREATES BET TRANSACTION
        Kafka->>+TransactionSvc: Consume: BonusDebited<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'Bet',<br/>amount: 50, freeze_amount: 50, bonus_amount: 0,<br/>user_id, round_id, game_id,<br/>balance_before: 220, balance_after: 170,<br/>status: 'completed')
        DB-->>-TransactionSvc: Bet transaction created (tx_id)

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed
    end

    rect rgb(255, 250, 240)
        Note over Kafka,GameProvider: GAME SERVICE UPDATES ROUND (SAGA STEP 2)
        Kafka->>+GameSvc: Consume: BonusDebited<br/>from bonus-events

        GameSvc->>+DB: UPDATE game_rounds<br/>SET bet_transaction_id = ?,<br/>status = 'active'<br/>WHERE round_id = 'round_1010'
        DB-->>-GameSvc: Round updated

        Note over GameSvc,GameProvider: WebSocket notification
        GameSvc->>GameProvider: WebSocket: BetConfirmed<br/>{roundId, newBalance: 170, txId}
        GameProvider->>GameProvider: Update UI<br/>Balance: 170 USD
        GameProvider->>Browser: Display new balance

        Note over Browser,GameProvider: User sees: Balance 170 USD<br/>Waiting for round result...
    end

    rect rgb(245, 255, 245)
        Note over Kafka,Analytics: ASYNC ANALYTICS PROCESSING
        Kafka->>Analytics: Consume: BonusDebited<br/>from bonus-events
        Note over Analytics: Update metrics<br/>Track player behavior
    end
```

### 3.2 Step-by-Step Explanation

#### Steps 1-3: Request Routing

1. User clicks "Spin" button in the game
2. Game Provider sends bet request to Casino API
3. API Gateway verifies Game Provider's API key
4. Rate limiting check: max 10 bets per second per user
5. Request forwarded to Game Integration Service

#### Steps 4-5: Wallet Selection & Idempotency

6. Game Service retrieves active wallet selection from Redis
7. Confirms user selected bonus wallet
8. Checks if round ID already exists (idempotency):
   - Prevents duplicate bets if request retried
   - Returns existing result if round found

#### Steps 6-9: Game Service - Create Round & Publish Event (Saga Start)

9. **Game Service** begins transaction in its own database (Game DB)
10. Creates game round record:
    - round_id: 'round_1010' (unique)
    - bet_amount: \$50
    - status: 'pending' (awaiting bonus service confirmation)
11. **Transactional Outbox Pattern:** Inserts `BetPlaced` event into `outbox_events` table
    - Event stored atomically with game round in SAME transaction
    - Ensures event survives crashes
12. Commits transaction
13. Returns **202 Accepted** to Game Provider (not 200 OK)
    - Response: `{success: true, pending: true, message: "Bet processing"}`
    - Game Provider shows "Processing..." to user
14. **Outbox Poller** (separate process) reads `outbox_events` table and publishes to Kafka
15. Event published to Kafka topic: `game-events`
    - Event: `BetPlaced {userId, amount: 50, roundId: 'round_1010', gameId}`

#### Steps 10-15: Bonus Service Consumes Event (Saga Step 1)

16. **Bonus Service** consumes `BetPlaced` event from `game-events` topic
17. Starts SERIALIZABLE transaction in Bonus DB (separate database)
18. Queries bonus account with row lock (`FOR UPDATE`)
19. Current state retrieved:
    - freeze_money: \$120
    - bonus_money: \$100
    - current_phase: 1
    - total: \$220

#### Step 16: Validation & Calculation

20. **Expiration check:** Verify bonus not expired ✓
21. **Funds validation:** Bet amount (re50) ≤ total balance (\$220) ✓
22. **Deduction calculation (Phase 1 logic):**
    - Bet amount: \$50
    - freeze_money: \$120
    - Since \$50 ≤ \$120, deduct entirely from freeze
    - **Result:** freeze: -\$50, bonus: \$0
    - **Phase:** Remains 1 (bonusMoney untouched)

#### Step 17: Update Bonus Account

23. Update bonus account:
    - freeze_money: \$120 → \$70
    - bonus_money: \$100 (unchanged)
    - current_phase: 1 (unchanged)
    - updated_at: NOW()

#### Step 18: Create Transaction

24. Bonus Service creates `Bet` transaction in Bonus DB:
    - type: **'Bet'** (not 'BonusBet')
    - amount: \$50
    - freeze_amount: \$50
    - bonus_amount: \$0
    - balance_before: \$220
    - balance_after: \$170
    - round_id: 'round_1010'
    - game_id: 'slots_megaways'

#### Step 19: Update Wager Progress

25. Wager progress incremented:
    - total_wagered: \$30 → \$80
    - requirement: \$200
    - progress: 40%
    - last_bet_at: NOW()

**Note:** All bets count toward wager, regardless of win/loss

#### Steps 20-22: Commit & Publish Event (Transactional Outbox)

26. **Transactional Outbox Pattern:** Insert `BonusDebited` event into `outbox_events` table
    - Event stored atomically with bonus account updates
27. Commit Bonus DB transaction (all-or-nothing)
28. Redis cache invalidated: `DEL bonus:userId`
29. **Outbox Poller** publishes event to Kafka topic: `bonus-events`
    - Event: `BonusDebited {userId, amount: 50, phase: 1, newBalance: 170, wagerProgress: 80/200, txId}`

#### Steps 23-25: Game Service Updates Round (Saga Step 2)

30. **Game Service** consumes `BonusDebited` event from `bonus-events` topic
31. Updates game round:
    - bet_transaction_id: (from event)
    - status: 'pending' → 'active'
32. **WebSocket notification** sent to Game Provider:
    - Event: `BetConfirmed {roundId: 'round_1010', newBalance: 170, txId}`

#### Step 26: UI Update

33. Game Provider receives WebSocket notification
34. Updates UI: Balance displays \$170 USD
35. User sees balance decrease by \$50
36. Game can now proceed with round (spin, card deal, etc.)

#### Step 27: Async Analytics Processing

37. **Analytics Service** also consumes `BonusDebited` event from `bonus-events` topic
38. Updates real-time dashboards
39. Tracks player behavior
40. Monitors for fraud detection
41. Feeds business intelligence systems

---

### 3.2.1 Saga Pattern Summary

This flow demonstrates the **Bet Placement Saga** using event choreography:

```
SAGA STEPS:
1. Game Service → Creates round → Publishes BetPlaced event
2. Bonus Service → Consumes event → Debits account → Publishes BonusDebited event
3. Game Service → Consumes event → Confirms round → Notifies Game Provider
4. Analytics Service → Consumes event → Updates metrics (parallel)

COMPENSATION (if failure):
- If Bonus Service fails to debit: Game Service can cancel round
- If Game Service crashes: Bonus Service event remains in Kafka, will be retried
- Transactional Outbox ensures events survive service crashes
```

**Benefits:**
- ✅ **Database-per-service:** Each service owns its own database
- ✅ **Eventual consistency:** Updates propagate within 1-2 seconds
- ✅ **Fault tolerance:** Events survive service crashes via Outbox Pattern
- ✅ **Scalability:** Services can scale independently
- ✅ **Idempotency:** Event consumers check Redis for duplicate event IDs

---

### 3.3 Win Flow - Phase 1

After the bet is placed, the game determines the outcome and calls the win endpoint to credit any winnings.

```mermaid
sequenceDiagram
    participant Browser as 🌐 Browser
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL
    participant Redis as 📦 Redis Cache

    rect rgb(240, 255, 255)
        Note over GameProvider,DB: CREDIT WIN (Phase 1)
        GameProvider->>GameProvider: Round completes<br/>Result: Win 80 USD

        GameProvider->>+APIGateway: POST /api/game/win<br/>{playerId, amount: 80,<br/>roundId: "round_1010"}
        APIGateway->>APIGateway: Verify API Key
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+DB: SELECT * FROM game_rounds<br/>WHERE round_id = 'round_1010'
        DB-->>-GameSvc: {bet_amount: 50, status: 'active'}

        GameSvc->>GameSvc: Validate:<br/>- Round exists ✓<br/>- Status = 'active' ✓

        GameSvc->>+BonusSvc: creditWin(userId, 80, "round_1010")

        BonusSvc->>+DB: BEGIN TRANSACTION
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ?<br/>FOR UPDATE
        DB-->>-BonusSvc: {freeze: 70, bonus: 100, phase: 1}

        BonusSvc->>BonusSvc: Phase 1: Credit to freezeMoney

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET freeze_money = 150,<br/>updated_at = NOW()
        DB-->>-BonusSvc: Updated

        BonusSvc->>+DB: UPDATE game_rounds<br/>SET win_amount = 80,<br/>status = 'completed',<br/>completed_at = NOW()
        DB-->>-BonusSvc: Round completed

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusCredited',<br/>payload: {userId, amount: 80, phase: 1,<br/>freezeAmount: 80, bonusAmount: 0,<br/>roundId, balanceBefore: 170, balanceAfter: 250})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        Note over BonusSvc,Kafka: Outbox Poller publishes event
        BonusSvc->>+Kafka: Publish: BonusCredited<br/>Topic: bonus-events
        Kafka-->>-BonusSvc: Published

        BonusSvc-->>-GameSvc: {success: true, newBalance: 250}

        GameSvc-->>-APIGateway: {success: true, transactionId,<br/>newBalance: 250, currency: "USD"}
        APIGateway-->>-GameProvider: 200 OK + response

        GameProvider->>GameProvider: Update UI<br/>Balance: 250 USD<br/>Win: +80 USD
        GameProvider->>Browser: Display win animation + new balance

        Note over Browser,GameProvider: User sees: YOU WIN 80 USD!<br/>New Balance: 250 USD
    end

    rect rgb(245, 240, 255)
        Note over Kafka,TransactionSvc: TRANSACTION SERVICE CREATES WIN TRANSACTION
        Kafka->>+TransactionSvc: Consume: BonusCredited<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'Win',<br/>amount: 80, freeze_amount: 80, bonus_amount: 0,<br/>user_id, round_id,<br/>balance_before: 170, balance_after: 250,<br/>status: 'completed')
        DB-->>-TransactionSvc: Win transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed
    end
```

### 3.4 Step-by-Step Explanation

#### Steps 1-3: Win Notification

1. Game round completes on Game Provider's server
2. Result: Player wins \$80 USD
3. Game Provider calls Casino API win endpoint
4. API Gateway verifies API key
5. Request forwarded to Game Service

#### Steps 4-5: Round Validation

6. Game Service queries game round by round_id
7. Validates:
   - Round exists ✓
   - Round status is 'active' (bet confirmed, awaiting result)
   - Bet amount matches (\$50)
8. Round found with bet_amount: \$50, status: 'active'

#### Steps 6-8: Transaction Initialization

9. **Game Service** publishes `BetWon` event to Kafka topic: `game-events` (via Transactional Outbox)
10. **Bonus Service** consumes `BetWon` event from Kafka
11. Starts database transaction
12. Queries bonus account with row lock
13. Current state:
    - freeze_money: \$70
    - bonus_money: \$100
    - current_phase: 1
    - total: \$170

#### Step 9: Phase 1 Credit Logic

13. **Phase 1 rule:** All winnings go to freezeMoney
14. Calculation:
    - Current freeze: \$70
    - Win amount: \$80
    - New freeze: \$70 + \$80 = \$150

#### Step 10: Update Bonus Account

15. Update bonus account:
    - freeze_money: \$70 → \$150
    - bonus_money: \$100 (unchanged)
    - current_phase: 1 (unchanged)

#### Step 11: Create Win Transaction

16. Transaction Service creates `Win` transaction:
    - type: **'Win'** (not 'BonusWin')
    - amount: \$80
    - freeze_amount: \$80
    - bonus_amount: \$0
    - balance_before: \$170
    - balance_after: \$250
    - round_id: 'round_1010'

#### Step 12: Update Game Round

17. Game round updated:
    - win_amount: \$80
    - win_transaction_id: link to Win transaction
    - status: 'pending' → 'completed'
    - completed_at: NOW()

#### Steps 13-15: Commit & Cache

18. Database transaction committed
19. Redis cache invalidated
20. Success response with new balance: \$250

#### Step 16: Response & Display

21. Response returned to Game Provider
22. Game Provider displays:
    - Win animation: "YOU WIN \$80!"
    - Updated balance: \$250 USD
23. User celebrates win 🎉

**Important:** Wager progress is NOT updated on wins, only on bets.

---

### 3.5 Database State After Phase 1

#### Initial State:
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 120.00       | 100.00      | 1             | active | 220.00
```

#### After Bet (\$50):
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 70.00        | 100.00      | 1             | active | 170.00

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_%
----------------|----------|------------------|-------------|---------------|------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 80.00         | 40.00
```

#### After Win (\$80):
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 150.00       | 100.00      | 1             | active | 250.00

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_%
----------------|----------|------------------|-------------|---------------|------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 80.00         | 40.00
                                                              ↑ unchanged

transactions:
id   | user_id  | type | amount | freeze_amount | bonus_amount | round_id   | balance_before | balance_after
-----|----------|------|--------|---------------|--------------|------------|----------------|---------------
tx-1 | user-123 | Bet  | 50.00  | 50.00         | 0.00         | round_1010 | 220.00         | 170.00
tx-2 | user-123 | Win  | 80.00  | 80.00         | 0.00         | round_1010 | 170.00         | 250.00

game_rounds:
id          | round_id   | user_id  | bet_amount | win_amount | bet_transaction_id | win_transaction_id | status    | completed_at
------------|------------|----------|------------|------------|--------------------|--------------------|-----------|------------------
round-uuid  | round_1010 | user-123 | 50.00      | 80.00      | tx-1               | tx-2               | completed | 2025-10-02 14:30:15
```

---

## 4. Bet Flow - Phase 2 (Bonus Money)

Phase 2 is triggered when a bet amount exceeds the available freezeMoney, causing the system to touch bonusMoney. Once in Phase 2, ALL subsequent bets and wins use bonusMoney exclusively.

**Phase Transition Trigger:** A bet that exceeds current `freezeMoney` causes the transition from Phase 1 to Phase 2. This is the critical moment when `bonusMoney` is first touched.

**Phase 2 Rules:**
- Bets deduct from `bonusMoney` only (even if `freezeMoney > 0`)
- Wins credit to `bonusMoney` only
- Transaction types: `BonusBet`, `BonusWin`, `CancelBonusBet`
- **CRITICAL:** All money is now considered bonus money, regardless of `freezeMoney` balance
- Phase CANNOT revert back to Phase 1 (except via Cancel Round - see Section 5)

**Phase Transition Logic (from requirements):**
```javascript
if (betAmount > currentFreezeMoney && currentFreezeMoney > 0) {
  // Split deduction: partial from freeze, remainder from bonus
  deductFromFreeze(currentFreezeMoney);
  deductFromBonus(betAmount - currentFreezeMoney);
  phase = 2; // TRANSITION TO PHASE 2
  transactionType = 'BonusBet';
}
```

### 4.1 Phase Transition Flow Diagram

```mermaid
sequenceDiagram
    participant Browser as 🌐 Browser
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant Redis as 📦 Redis Cache
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL
    participant Kafka as 📨 Kafka

    rect rgb(255, 240, 240)
        Note over Browser,DB: BET TRIGGERS PHASE TRANSITION
        Browser->>GameProvider: User clicks "Spin"
        GameProvider->>+APIGateway: POST /api/game/bet<br/>{playerId, amount: 15, roundId: "round_2020"}
        APIGateway->>APIGateway: Verify API Key
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+Redis: GET player:userId:active_wallet
        Redis-->>-GameSvc: {type: "bonus", currency: "USD"}

        GameSvc->>GameSvc: Check idempotency (round_2020)

        GameSvc->>+BonusSvc: placeBet(userId, 15, "round_2020")

        BonusSvc->>+DB: BEGIN TRANSACTION
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ? FOR UPDATE
        DB-->>-BonusSvc: {freeze: 10, bonus: 100,<br/>phase: 1, total: 110}

        BonusSvc->>BonusSvc: calculateDeduction(betAmount: 15)<br/>freezeMoney: 10<br/>15 > 10 → PHASE TRANSITION!<br/><br/>Result:<br/>- freeze: 10 (all remaining)<br/>- bonus: 5 (remaining amount)<br/>- NEW PHASE: 2

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET freeze_money = 0,<br/>bonus_money = 95,<br/>current_phase = 2,<br/>updated_at = NOW()
        DB-->>-BonusSvc: Updated - Phase transitioned!

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET total_wagered = total_wagered + 15
        DB-->>-BonusSvc: Wager updated

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusDebited',<br/>payload: {userId, amount: 15, phase: 2,<br/>freezeAmount: 10, bonusAmount: 5,<br/>roundId, balanceBefore: 110, balanceAfter: 95})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        Note over BonusSvc,Kafka: Outbox Poller publishes event
        BonusSvc->>+Kafka: Publish: BonusDebited<br/>Topic: bonus-events
        Kafka-->>-BonusSvc: Published

        BonusSvc-->>-GameSvc: {success: true,<br/>newBalance: 95,<br/>phase: 2,<br/>phaseTransitioned: true}

        GameSvc->>+DB: INSERT INTO game_rounds
        DB-->>-GameSvc: Round created

        GameSvc-->>-APIGateway: {success: true, balance: 95}
        APIGateway-->>-GameProvider: 200 OK

        GameProvider->>Browser: Balance: 95 USD

        Note over Browser,GameProvider: ⚠️ PHASE TRANSITION OCCURRED<br/>All future bets from bonusMoney
    end

    rect rgb(245, 240, 255)
        Note over Kafka,TransactionSvc: TRANSACTION SERVICE CREATES BONUSBET
        Kafka->>+TransactionSvc: Consume: BonusDebited<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'BonusBet',<br/>amount: 15, freeze_amount: 10, bonus_amount: 5,<br/>user_id, round_id,<br/>balance_before: 110, balance_after: 95,<br/>status: 'completed')
        DB-->>-TransactionSvc: BonusBet transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed
    end
```

### 4.2 Step-by-Step Explanation

#### Steps 1-6: Request Routing (Standard)

1. User clicks "Spin" button
2. Game Provider sends bet request with amount \$15
3. API Gateway verifies API key
4. Game Service retrieves active wallet from Redis
5. Idempotency check passes (new round_id)
6. Request forwarded to Bonus Service

#### Steps 7-9: Bonus Account State

7. Database transaction started
8. Bonus account queried with row lock
9. **Current state:**
   - freeze_money: \$10
   - bonus_money: \$100
   - current_phase: 1
   - total: \$110

#### Step 10: Phase Transition Detection ⚠️

10. **Deduction calculation:**
    - Bet amount: \$15
    - Available freeze: \$10
    - **Critical:** \$15 > \$10
    - **Trigger:** PHASE TRANSITION!

11. **Split deduction:**
    - From freeze: \$10 (all remaining)
    - From bonus: \$5 (remaining amount)
    - Total deducted: \$15

12. **Phase change:**
    - current_phase: 1 → **2**

#### Step 11: Update Bonus Account

13. Bonus account updated:
    - freeze_money: \$10 → **\$0**
    - bonus_money: \$100 → **\$95**
    - current_phase: 1 → **2** ⚠️
    - **Important:** Phase 2 is now permanent (until cancel round)

#### Step 12: Create BonusBet Transaction

14. Transaction created with type **'BonusBet'** (not 'Bet'):
    - amount: \$15
    - freeze_amount: \$10 (tracks split)
    - bonus_amount: \$5 (tracks split)
    - This split tracking is critical for cancel round logic

#### Steps 13-16: Commit & Response

15. Wager progress updated: +\$15
16. Transaction committed
17. Cache invalidated
18. Response includes `phaseTransitioned: true` flag

#### Step 17: Event Publishing

19. Kafka event published: `phase.transitioned`
20. Analytics can track:
    - When users transition to Phase 2
    - Average bets until transition
    - Phase 2 completion rates

**Critical Point:** Once in Phase 2, the user CANNOT return to Phase 1 through normal gameplay. Only a cancel round operation can reset to Phase 1 if it restores freezeMoney > 0.

---

### 4.3 Regular Bet in Phase 2 Diagram

Once in Phase 2, all subsequent bets use bonusMoney exclusively, even if freezeMoney were somehow restored.

```mermaid
sequenceDiagram
    participant Browser as 🌐 Browser
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant Redis as 📦 Redis Cache
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL

    rect rgb(245, 245, 255)
        Note over Browser,DB: BET IN PHASE 2 (Already Transitioned)
        Browser->>GameProvider: User clicks "Spin"
        GameProvider->>+APIGateway: POST /api/game/bet<br/>{playerId, amount: 20, roundId: "round_3030"}
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+Redis: GET player:userId:active_wallet
        Redis-->>-GameSvc: {type: "bonus"}

        GameSvc->>+BonusSvc: placeBet(userId, 20, "round_3030")

        BonusSvc->>+DB: BEGIN TRANSACTION
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>FOR UPDATE
        DB-->>-BonusSvc: {freeze: 0, bonus: 95,<br/>phase: 2}

        BonusSvc->>BonusSvc: calculateDeduction(20)<br/>Phase: 2<br/>→ Deduct from bonus only<br/>→ freeze: 0, bonus: 20

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET bonus_money = 75
        DB-->>-BonusSvc: Updated

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET total_wagered = total_wagered + 20
        DB-->>-BonusSvc: Updated

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusDebited',<br/>payload: {userId, amount: 20, phase: 2,<br/>freezeAmount: 0, bonusAmount: 20,<br/>roundId: "round_3030", balanceBefore: 95, balanceAfter: 75})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache cleared

        Note over BonusSvc,DB: Outbox Poller publishes event
        BonusSvc->>+DB: Poll outbox_events
        DB-->>-BonusSvc: Unpublished events
        BonusSvc->>+DB: Publish: BonusDebited<br/>Topic: bonus-events
        DB-->>-BonusSvc: Published
    end

    rect rgb(245, 240, 255)
        Note over DB,TransactionSvc: TRANSACTION SERVICE CREATES BONUSBET
        DB->>+TransactionSvc: Consume: BonusDebited<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'BonusBet',<br/>amount: 20, freeze_amount: 0, bonus_amount: 20,<br/>user_id, round_id: "round_3030",<br/>balance_before: 95, balance_after: 75,<br/>status: 'completed')
        DB-->>-TransactionSvc: BonusBet transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed

        BonusSvc-->>-GameSvc: {success: true, balance: 75, phase: 2}
        GameSvc-->>-APIGateway: {success: true, balance: 75}
        APIGateway-->>-GameProvider: 200 OK

        GameProvider->>Browser: Balance: 75 USD

        Note over Browser,GameProvider: User sees: Balance 75 USD<br/>Still in Phase 2
    end
```

### 4.4 Step-by-Step Explanation

#### Steps 1-6: Standard Request Flow

1. User places another bet (\$20)
2. Request routed through API Gateway
3. Game Service retrieves wallet selection
4. Bonus Service called to process bet
5. Transaction started
6. Bonus account queried

#### Step 7: Phase 2 State Detected

7. **Bonus account state:**
   - freeze_money: \$0
   - bonus_money: \$95
   - **current_phase: 2** ⚠️

#### Step 8: Phase 2 Deduction Logic

8. **Phase 2 calculation rule:**
   - Bet amount: \$20
   - **Ignore freezeMoney** (even if > 0)
   - **Deduct from bonusMoney only**
   - Result: bonus: -\$20

9. **Why ignore freezeMoney?**
   - Phase 2 is irreversible in normal gameplay
   - All money is considered "bonus money"
   - Simplifies refund logic (freeze = 0 means no refund)

#### Steps 9-10: Update & Transaction

10. Update bonus account:
    - bonus_money: \$95 → \$75
    - freeze_money: remains \$0
    - current_phase: remains 2

11. Create BonusBet transaction:
    - type: 'BonusBet'
    - freeze_amount: \$0
    - bonus_amount: \$20

#### Steps 11-15: Complete & Response

12. Wager progress updated: +\$20
13. Transaction committed
14. Cache invalidated
15. Balance returned: \$75

**Key Difference from Phase 1:**
- Transaction type: 'BonusBet' (not 'Bet')
- Only bonusMoney touched
- freezeMoney completely ignored

---

### 4.5 Win Flow - Phase 2 Diagram

```mermaid
sequenceDiagram
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL
    participant Redis as 📦 Redis Cache

    rect rgb(240, 255, 240)
        Note over GameProvider,DB: CREDIT WIN (Phase 2)
        GameProvider->>GameProvider: Round completes<br/>Result: Win 50 USD

        GameProvider->>+APIGateway: POST /api/game/win<br/>{playerId, amount: 50, roundId}
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+BonusSvc: creditWin(userId, 50, roundId)

        BonusSvc->>+DB: BEGIN TRANSACTION
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>FOR UPDATE
        DB-->>-BonusSvc: {freeze: 0, bonus: 75, phase: 2}

        BonusSvc->>BonusSvc: Phase 2: Credit to bonusMoney

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET bonus_money = 125
        DB-->>-BonusSvc: Updated

        BonusSvc->>+DB: UPDATE game_rounds<br/>SET win_amount = 50, status = 'completed'
        DB-->>-BonusSvc: Updated

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusCredited',<br/>payload: {userId, amount: 50, phase: 2,<br/>freezeAmount: 0, bonusAmount: 50,<br/>roundId, balanceBefore: 75, balanceAfter: 125})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache cleared

        Note over BonusSvc,DB: Outbox Poller publishes event
        BonusSvc->>+DB: Poll outbox_events
        DB-->>-BonusSvc: Unpublished events
        BonusSvc->>+DB: Publish: BonusCredited<br/>Topic: bonus-events
        DB-->>-BonusSvc: Published
    end

    rect rgb(245, 255, 240)
        Note over DB,TransactionSvc: TRANSACTION SERVICE CREATES BONUSWIN
        DB->>+TransactionSvc: Consume: BonusCredited<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'BonusWin',<br/>amount: 50, freeze_amount: 0, bonus_amount: 50,<br/>user_id, round_id,<br/>balance_before: 75, balance_after: 125,<br/>status: 'completed')
        DB-->>-TransactionSvc: BonusWin transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed

        BonusSvc-->>-GameSvc: {success: true, balance: 125}
        GameSvc-->>-APIGateway: {success: true, balance: 125}
        APIGateway-->>-GameProvider: 200 OK

        GameProvider->>GameProvider: Display win + new balance

        Note over GameProvider: User sees: YOU WIN 50 USD!<br/>Balance: 125 USD (all bonusMoney)
    end
```

### 4.6 Step-by-Step Explanation

#### Steps 1-5: Win Notification

1. Game round completes with win: \$50
2. Game Provider sends win request
3. Request routed to Bonus Service
4. Transaction started
5. Bonus account queried with lock

#### Step 6: Phase 2 Detected

6. **Bonus account state:**
   - freeze_money: \$0
   - bonus_money: \$75
   - **current_phase: 2**

#### Step 7: Phase 2 Credit Logic

7. **Phase 2 rule:** All winnings go to bonusMoney
8. Calculation:
   - Current bonus: \$75
   - Win amount: \$50
   - New bonus: \$75 + \$50 = \$125

#### Steps 8-10: Update & Transaction

9. Update bonus account:
   - bonus_money: \$75 → \$125
   - freeze_money: remains \$0

10. Create BonusWin transaction:
    - type: **'BonusWin'** (not 'Win')
    - amount: \$50
    - freeze_amount: \$0
    - bonus_amount: \$50

11. Update game round status to 'completed'

#### Steps 11-14: Complete & Response

12. Transaction committed
13. Cache invalidated
14. New balance returned: \$125
15. Game displays win animation

**Critical Point:** ALL money is now bonusMoney (\$125). If user cancels bonus at this point, they receive \$0 refund because freezeMoney = \$0.

---

### 4.7 Database State After Phase 2

#### Initial State (Phase 1):
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 10.00        | 100.00      | 1             | active | 110.00
```

#### After Transition Bet (\$15):
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 0.00         | 95.00       | 2             | active | 95.00
                                                          ↑ Transitioned to Phase 2

transactions:
id   | user_id  | type      | amount | freeze_amount | bonus_amount | round_id   | balance_before | balance_after
-----|----------|-----------|--------|---------------|--------------|------------|----------------|---------------
tx-1 | user-123 | BonusBet  | 15.00  | 10.00         | 5.00         | round_2020 | 110.00         | 95.00
                              ↑ Split deduction: 10 from freeze + 5 from bonus

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_%
----------------|----------|------------------|-------------|---------------|------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 95.00         | 47.50
```

#### After Phase 2 Bet (\$20):
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 0.00         | 75.00       | 2             | active | 75.00

transactions:
id   | user_id  | type      | amount | freeze_amount | bonus_amount | round_id   | balance_before | balance_after
-----|----------|-----------|--------|---------------|--------------|------------|----------------|---------------
tx-2 | user-123 | BonusBet  | 20.00  | 0.00          | 20.00        | round_3030 | 95.00          | 75.00
                              ↑ Pure bonus bet (Phase 2)

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_%
----------------|----------|------------------|-------------|---------------|------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 115.00        | 57.50
```

#### After Phase 2 Win (\$50):
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 0.00         | 125.00      | 2             | active | 125.00

transactions:
id   | user_id  | type      | amount | freeze_amount | bonus_amount | round_id   | balance_before | balance_after
-----|----------|-----------|--------|---------------|--------------|------------|----------------|---------------
tx-3 | user-123 | BonusWin  | 50.00  | 0.00          | 50.00        | round_3030 | 75.00          | 125.00
                              ↑ Win credited to bonus (Phase 2)

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_%
----------------|----------|------------------|-------------|---------------|------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 115.00        | 57.50
                                                              ↑ unchanged (wins don't count)
```

---

### 4.8 Phase Comparison Table

| Aspect | Phase 1 | Phase 2 |
|--------|---------|---------|
| **Trigger** | Default starting phase | Bet amount > freezeMoney |
| **Bet deduction** | freezeMoney only | bonusMoney only |
| **Win credit** | freezeMoney only | bonusMoney only |
| **Transaction type** | `Bet` / `Win` | `BonusBet` / `BonusWin` |
| **freezeMoney used?** | Yes, exclusively | No, ignored |
| **bonusMoney used?** | No, untouched | Yes, exclusively |
| **Can revert to Phase 1?** | N/A (already Phase 1) | Only via Cancel Round |
| **Cancel bonus refund** | MIN(freeze, deposit) | \$0 (no freeze remaining) |
| **Wager tracking** | All bets count | All bets count |
| **Player perception** | Playing with own money | Playing with bonus money |

**Key Insight:**

Phase 1 protects player's deposited funds (freezeMoney) while tracking bonus money separately. Once Phase 2 is triggered, ALL money becomes "bonus money" in the player's perception, even though there may have been freezeMoney before. This makes the bonus mechanics fair and transparent:

- **Phase 1:** "I'm playing with my \$100 deposit, and I have \$100 bonus waiting"
- **Phase 2:** "I'm now playing with bonus money, and I know it's all or nothing"

---

## 5. Cancel Round Flow - Handle Errors and Refunds

The Cancel Round Flow handles bet refunds when the Game Provider encounters an error during gameplay. This operation must refund the exact same proportion of funds (freeze/bonus) that were originally deducted, and potentially reset the bonus phase if freezeMoney is restored.

**Cancel Round Purpose:** When a game error occurs (network timeout, server crash, etc.), the Game Provider calls `/api/game/cancelRound` to refund the bet. The system must:
1. Find the original bet transaction
2. Refund the **exact same amounts** to `freezeMoney` and `bonusMoney`
3. Create a compensating transaction (`CancelBet` or `CancelBonusBet`)
4. Potentially **reset phase** from 2 back to 1 if `freezeMoney` is restored to > 0

**Phase Reset Capability:** This is the ONLY flow that can revert Phase 2 back to Phase 1, because it's restoring the account to a previous valid state.

### 5.1 Business Rules

#### Critical Cancel Rules:

1. **Proportional Refund:** Refund EXACT amounts originally deducted
   - If bet used `freeze: 10, bonus: 5` → refund `freeze: 10, bonus: 5`
   - NOT simply `total: 15` to one account

2. **Phase Reset Logic:**
   - If refund restores `freezeMoney > 0` AND `current_phase = 2`
   - Then **RESET phase to 1**
   - Future bets will deduct from freezeMoney again

3. **Wager Rollback:** Subtract bet amount from wager progress
   - `totalWagered -= betAmount`
   - Ensures fair wager tracking

4. **Idempotency:** Multiple cancel calls return same result

5. **Round Status:** Update to 'cancelled' (not 'completed')

#### Scenarios Requiring Cancel:

| Scenario | Cause | Action |
|----------|-------|--------|
| **Game Server Crash** | Technical failure during round | Refund bet |
| **Network Timeout** | Connection lost mid-round | Refund bet |
| **Invalid Game State** | Corrupted game data | Refund bet |
| **Provider Error** | Bug in game logic | Refund bet |
| **Player Disconnect** | Connection lost before result | Refund bet |

**Key Point:** Player may have placed additional bets between original bet and cancellation!

#### API Endpoint:

```http
POST /api/game/cancelRound
Content-Type: application/json
Authorization: ApiKey <game_provider_api_key>

Request:
{
  "playerId": "user-uuid-123",
  "roundId": "round_1010"
}

Response:
{
  "success": true,
  "refundedAmount": 15.00,
  "newBalance": 110.00,
  "phaseReset": true,
  "currency": "USD"
}
```

---

### 5.2 Cancel Round - Phase Transition with Reset

This is the most complex scenario: A bet caused phase transition, then gets cancelled, resetting back to Phase 1.

#### Sequence Diagram

```mermaid
sequenceDiagram
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL
    participant Redis as 📦 Redis Cache
    participant Kafka as 📨 Kafka

    rect rgb(255, 240, 240)
        Note over GameProvider,DB: ERROR OCCURRED - CANCEL ROUND

        GameProvider->>GameProvider: Game error detected<br/>Round: round_2020<br/>Must refund player

        GameProvider->>+APIGateway: POST /api/game/cancelRound<br/>{playerId: "user123",<br/>roundId: "round_2020"}
        APIGateway->>APIGateway: Verify API Key
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+DB: SELECT * FROM game_rounds<br/>WHERE round_id = 'round_2020'<br/>FOR UPDATE
        DB-->>-GameSvc: {round_id: 'round_2020',<br/>bet_amount: 15,<br/>status: 'pending',<br/>user_id}

        GameSvc->>GameSvc: Validate:<br/>- Round exists ✓<br/>- Status IN ('pending', 'active') ✓<br/>- Can be cancelled ✓

        GameSvc->>+BonusSvc: cancelRound(userId, "round_2020")

        BonusSvc->>+DB: BEGIN TRANSACTION<br/>ISOLATION LEVEL SERIALIZABLE
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM transactions<br/>WHERE round_id = 'round_2020'<br/>AND transaction_type IN ('Bet', 'BonusBet')
        DB-->>-BonusSvc: {type: 'BonusBet',<br/>amount: 15,<br/>freeze_amount: 10,<br/>bonus_amount: 5}

        BonusSvc->>BonusSvc: Original bet split:<br/>freeze: 10<br/>bonus: 5<br/>→ Must refund SAME split

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ?<br/>FOR UPDATE
        DB-->>-BonusSvc: {freeze: 0, bonus: 95,<br/>phase: 2, total: 95}

        BonusSvc->>BonusSvc: Calculate refund:<br/>Current: 0 freeze + 95 bonus<br/>Refund: +10 freeze + 5 bonus<br/>Result: 10 freeze + 100 bonus

        BonusSvc->>BonusSvc: Phase reset check:<br/>freezeMoney will be > 0<br/>Current phase = 2<br/>→ RESET TO PHASE 1 ⚠️

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET freeze_money = 10,<br/>bonus_money = 100,<br/>current_phase = 1,<br/>updated_at = NOW()
        DB-->>-BonusSvc: Updated - Phase reset!

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET total_wagered = total_wagered - 15,<br/>last_bet_at = NOW()
        DB-->>-BonusSvc: Wager rolled back

        BonusSvc->>+DB: UPDATE game_rounds<br/>SET status = 'cancelled',<br/>cancelled_at = NOW()<br/>WHERE round_id = 'round_2020'
        DB-->>-BonusSvc: Round cancelled

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusRefunded',<br/>payload: {userId, amount: 15,<br/>freezeAmount: 10, bonusAmount: 5,<br/>roundId: 'round_2020', transactionType: 'CancelBonusBet',<br/>balanceBefore: 95, balanceAfter: 110,<br/>phaseReset: true, newPhase: 1})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed successfully

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        Note over BonusSvc,DB: Outbox Poller publishes event
        BonusSvc->>+DB: Poll outbox_events
        DB-->>-BonusSvc: Unpublished events
        BonusSvc->>+DB: Publish: BonusRefunded<br/>Topic: bonus-events
        DB-->>-BonusSvc: Published
    end

    rect rgb(255, 245, 250)
        Note over DB,TransactionSvc: TRANSACTION SERVICE CREATES CANCELBONUSBET
        DB->>+TransactionSvc: Consume: BonusRefunded<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'CancelBonusBet',<br/>amount: 15, freeze_amount: 10, bonus_amount: 5,<br/>user_id, round_id: 'round_2020',<br/>balance_before: 95, balance_after: 110,<br/>status: 'completed')
        DB-->>-TransactionSvc: CancelBonusBet transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed

        BonusSvc-->>-GameSvc: {success: true,<br/>refundedAmount: 15,<br/>newBalance: 110,<br/>phaseReset: true,<br/>newPhase: 1}

        GameSvc-->>-APIGateway: {success: true,<br/>refundedAmount: 15,<br/>newBalance: 110,<br/>phaseReset: true}
        APIGateway-->>-GameProvider: 200 OK + response

        GameProvider->>GameProvider: Log cancellation<br/>Update internal state

        Note over GameProvider: Bet refunded<br/>Player restored to:<br/>10 freeze + 100 bonus = 110<br/>PHASE 1 (reset!)
    end

    rect rgb(240, 255, 240)
        Note over BonusSvc,Kafka: ASYNC EVENT
        BonusSvc->>+Kafka: Publish: round.cancelled<br/>{userId, roundId: 'round_2020',<br/>refundAmount: 15,<br/>phaseReset: true,<br/>newPhase: 1}
        Kafka-->>-BonusSvc: Published

        Kafka->>Analytics: Consume event
        Note over Analytics: Track cancellations<br/>Monitor error rates
    end
```

---

### 5.3 Step-by-Step Explanation

#### Steps 1-3: Error Detection & Cancel Request

1. **Error occurs:** Game Provider's server encounters error during round
2. **Error type:** Could be crash, timeout, invalid state, etc.
3. **Decision:** Game Provider decides to cancel round and refund player
4. **API call:** Game Provider calls Casino's cancelRound endpoint
5. **Authentication:** API Gateway verifies API key
6. **Routing:** Request forwarded to Game Integration Service

#### Steps 4-5: Round Validation

7. **Query round:** Game Service queries `game_rounds` table by `round_id`
8. **Row lock:** `FOR UPDATE` prevents concurrent operations
9. **Validation checks:**
   - Round exists in database ✓
   - Round status IN ('pending', 'active') - not already completed/cancelled ✓
   - Round belongs to correct user ✓

**Important:** Can cancel rounds with status 'pending' (bet not confirmed) or 'active' (bet confirmed but not completed). Cannot cancel 'completed' or 'cancelled' rounds.

#### Steps 6-8: Find Original Bet Transaction

11. **Game Service** publishes `RoundCancelled` event to Kafka topic: `game-events` (via Transactional Outbox)
12. **Bonus Service** consumes `RoundCancelled` event from Kafka
13. Starts SERIALIZABLE transaction
14. Queries original bet transaction by round_id
15. **Critical data retrieved:**
    - type: 'BonusBet' (indicates it was a Phase 2 bet)
    - amount: 15
    - **freeze_amount: 10** ← Must refund this to freeze
    - **bonus_amount: 5** ← Must refund this to bonus

**This is the key:** We MUST refund the same split, not just total \$15

#### Step 9: Proportional Refund Logic

15. **Original deduction analysis:**
    - Bet amount: \$15
    - Split: \$10 from freeze + \$5 from bonus
    - This indicates the bet caused Phase 1→2 transition

16. **Refund calculation:**
    - Refund to freeze: +\$10
    - Refund to bonus: +\$5
    - Total refund: \$15

**Why proportional?** Maintains fairness, enables phase reset logic, accurate accounting

#### Step 10-11: Calculate New State & Phase Reset

19. **New balance calculation:**
    - freeze_money: \$0 + \$10 = **\$10**
    - bonus_money: \$95 + \$5 = **\$100**
    - total: \$110

20. **Phase reset check:**
    - Will freezeMoney > 0? **YES** (\$10)
    - Is current_phase = 2? **YES**
    - **Condition met:** RESET to Phase 1 ⚠️

**Critical business rule:** If refund restores freezeMoney AND currently in Phase 2, reset to Phase 1

#### Step 12-15: Update, Rollback & Complete

21. **Database update:**
    - freeze_money: \$0 → **\$10**
    - bonus_money: \$95 → **\$100**
    - current_phase: 2 → **1** ⚠️ RESET!

22. **Create CancelBonusBet transaction** with split amounts

23. **Wager rollback:** totalWagered -= \$15 (as if bet never happened)

24. **Round status:** 'pending' → 'cancelled'

25. **Transaction committed** atomically

**Fair outcome:** Cancellation undoes the phase transition

---

### 5.4 Cancel Round - Phase 1 (No Reset)

Simpler scenario: Cancel a Phase 1 bet that only used freezeMoney.

#### Sequence Diagram

```mermaid
sequenceDiagram
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL
    participant Redis as 📦 Redis Cache

    rect rgb(255, 245, 235)
        Note over GameProvider,DB: CANCEL PHASE 1 BET (No Reset)

        GameProvider->>+APIGateway: POST /api/game/cancelRound<br/>{playerId, roundId: "round_1010"}
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+DB: SELECT * FROM game_rounds<br/>WHERE round_id = 'round_1010'<br/>FOR UPDATE
        DB-->>-GameSvc: {bet_amount: 50, status: 'pending'}

        GameSvc->>+BonusSvc: cancelRound(userId, "round_1010")

        BonusSvc->>+DB: BEGIN TRANSACTION
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM transactions<br/>WHERE round_id = 'round_1010'<br/>AND transaction_type = 'Bet'
        DB-->>-BonusSvc: {type: 'Bet',<br/>amount: 50,<br/>freeze_amount: 50,<br/>bonus_amount: 0}

        BonusSvc->>BonusSvc: Original bet:<br/>freeze: 50, bonus: 0<br/>→ Refund same amounts

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ?<br/>FOR UPDATE
        DB-->>-BonusSvc: {freeze: 70, bonus: 100,<br/>phase: 1, total: 170}

        BonusSvc->>BonusSvc: Calculate refund:<br/>Current: 70 freeze + 100 bonus<br/>Refund: +50 freeze<br/>Result: 120 freeze + 100 bonus

        BonusSvc->>BonusSvc: Phase reset check:<br/>freezeMoney will be > 0? YES (120)<br/>Current phase = 1<br/>→ NO RESET (already Phase 1)

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET freeze_money = 120,<br/>updated_at = NOW()
        DB-->>-BonusSvc: Updated

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET total_wagered = total_wagered - 50
        DB-->>-BonusSvc: Wager rolled back

        BonusSvc->>+DB: UPDATE game_rounds<br/>SET status = 'cancelled'
        DB-->>-BonusSvc: Updated

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusRefunded',<br/>payload: {userId, amount: 50,<br/>freezeAmount: 50, bonusAmount: 0,<br/>roundId: 'round_1010', transactionType: 'CancelBet',<br/>balanceBefore: 170, balanceAfter: 220,<br/>phaseReset: false})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        Note over BonusSvc,DB: Outbox Poller publishes event
        BonusSvc->>+DB: Poll outbox_events
        DB-->>-BonusSvc: Unpublished events
        BonusSvc->>+DB: Publish: BonusRefunded<br/>Topic: bonus-events
        DB-->>-BonusSvc: Published
    end

    rect rgb(255, 250, 245)
        Note over DB,TransactionSvc: TRANSACTION SERVICE CREATES CANCELBET
        DB->>+TransactionSvc: Consume: BonusRefunded<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'CancelBet',<br/>amount: 50, freeze_amount: 50, bonus_amount: 0,<br/>user_id, round_id: 'round_1010',<br/>balance_before: 170, balance_after: 220,<br/>status: 'completed')
        DB-->>-TransactionSvc: CancelBet transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed

        BonusSvc-->>-GameSvc: {success: true,<br/>refundedAmount: 50,<br/>newBalance: 220,<br/>phaseReset: false}

        GameSvc-->>-APIGateway: {success: true, newBalance: 220}
        APIGateway-->>-GameProvider: 200 OK

        Note over GameProvider: Bet refunded<br/>120 freeze + 100 bonus = 220<br/>Phase 1 (no change)
    end
```

#### Key Differences:

1. **Original bet:** Only used freezeMoney (\$50)
   - freeze_amount: 50, bonus_amount: 0

2. **Current state:** Player still in Phase 1
   - freeze: 70, bonus: 100, phase: 1

3. **Refund calculation:**
   - Refund to freeze: +\$50
   - New freeze: 70 + 50 = 120

4. **Phase reset check:**
   - freezeMoney will be > 0? YES (120)
   - Current phase = 2? **NO (still 1)**
   - **Result:** NO reset needed (already in Phase 1)

5. **Transaction type:** 'CancelBet' (not 'CancelBonusBet')

---

### 5.5 Cancel Round - Phase 2 (No Reset)

Another scenario: Cancel a Phase 2 bet that only used bonusMoney.

#### Sequence Diagram

```mermaid
sequenceDiagram
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant BonusSvc as 🎁 Bonus Service
    participant TransactionSvc as 📊 Transaction Service
    participant DB as 🗄️ PostgreSQL
    participant Redis as 📦 Redis Cache

    rect rgb(240, 245, 255)
        Note over GameProvider,DB: CANCEL PHASE 2 BET (No Reset)

        GameProvider->>+APIGateway: POST /api/game/cancelRound<br/>{playerId, roundId: "round_3030"}
        APIGateway->>+GameSvc: Forward request

        GameSvc->>+DB: SELECT * FROM game_rounds<br/>WHERE round_id = 'round_3030'<br/>FOR UPDATE
        DB-->>-GameSvc: {bet_amount: 20, status: 'pending'}

        GameSvc->>+BonusSvc: cancelRound(userId, "round_3030")

        BonusSvc->>+DB: BEGIN TRANSACTION
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM transactions<br/>WHERE round_id = 'round_3030'<br/>AND transaction_type = 'BonusBet'
        DB-->>-BonusSvc: {type: 'BonusBet',<br/>amount: 20,<br/>freeze_amount: 0,<br/>bonus_amount: 20}

        BonusSvc->>BonusSvc: Original bet:<br/>freeze: 0, bonus: 20<br/>→ Refund to bonus only

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ?<br/>FOR UPDATE
        DB-->>-BonusSvc: {freeze: 0, bonus: 75,<br/>phase: 2, total: 75}

        BonusSvc->>BonusSvc: Calculate refund:<br/>Current: 0 freeze + 75 bonus<br/>Refund: +20 bonus<br/>Result: 0 freeze + 95 bonus

        BonusSvc->>BonusSvc: Phase reset check:<br/>freezeMoney will be > 0? NO (0)<br/>→ NO RESET (stays Phase 2)

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET bonus_money = 95,<br/>updated_at = NOW()
        DB-->>-BonusSvc: Updated

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET total_wagered = total_wagered - 20
        DB-->>-BonusSvc: Wager rolled back

        BonusSvc->>+DB: UPDATE game_rounds<br/>SET status = 'cancelled'
        DB-->>-BonusSvc: Updated

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusRefunded',<br/>payload: {userId, amount: 20,<br/>freezeAmount: 0, bonusAmount: 20,<br/>roundId: 'round_3030', transactionType: 'CancelBonusBet',<br/>balanceBefore: 75, balanceAfter: 95,<br/>phaseReset: false})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        Note over BonusSvc,DB: Outbox Poller publishes event
        BonusSvc->>+DB: Poll outbox_events
        DB-->>-BonusSvc: Unpublished events
        BonusSvc->>+DB: Publish: BonusRefunded<br/>Topic: bonus-events
        DB-->>-BonusSvc: Published
    end

    rect rgb(250, 245, 255)
        Note over DB,TransactionSvc: TRANSACTION SERVICE CREATES CANCELBONUSBET
        DB->>+TransactionSvc: Consume: BonusRefunded<br/>from bonus-events

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'CancelBonusBet',<br/>amount: 20, freeze_amount: 0, bonus_amount: 20,<br/>user_id, round_id: 'round_3030',<br/>balance_before: 75, balance_after: 95,<br/>status: 'completed')
        DB-->>-TransactionSvc: CancelBonusBet transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed

        BonusSvc-->>-GameSvc: {success: true,<br/>refundedAmount: 20,<br/>newBalance: 95,<br/>phaseReset: false}

        GameSvc-->>-APIGateway: {success: true, newBalance: 95}
        APIGateway-->>-GameProvider: 200 OK

        Note over GameProvider: Bet refunded<br/>0 freeze + 95 bonus = 95<br/>Phase 2 (no change)
    end
```

#### Key Characteristics:

1. **Original bet:** Only bonusMoney used
   - freeze_amount: 0, bonus_amount: 20

2. **Current state:** Phase 2
   - freeze: 0, bonus: 75, phase: 2

3. **Refund calculation:**
   - Refund to freeze: +\$0
   - Refund to bonus: +\$20
   - New bonus: 75 + 20 = 95

4. **Phase reset check:**
   - freezeMoney will be > 0? **NO (remains 0)**
   - **Result:** NO reset, stays in Phase 2

---

### 5.6 Phase Reset Logic

#### Decision Tree:

```
┌─────────────────────────────────────┐
│ Cancel Round Request Received       │
└────────────────┬────────────────────┘
                 │
                 ▼
┌─────────────────────────────────────┐
│ Query Original Bet Transaction      │
│ - Get freeze_amount                 │
│ - Get bonus_amount                  │
└────────────────┬────────────────────┘
                 │
                 ▼
┌─────────────────────────────────────┐
│ Calculate Refund Amounts            │
│ - Refund freeze_amount to freeze    │
│ - Refund bonus_amount to bonus      │
└────────────────┬────────────────────┘
                 │
                 ▼
┌─────────────────────────────────────┐
│ Will freezeMoney > 0 after refund?  │
└────────┬────────────────────┬───────┘
         │ NO                 │ YES
         ▼                    ▼
┌────────────────┐   ┌────────────────┐
│ No Phase Reset │   │ Current Phase? │
│ (stays Phase 2)│   └────┬───────────┘
└────────────────┘        │
                          │
              ┌───────────┴───────────┐
              │                       │
        Phase = 1             Phase = 2
              │                       │
              ▼                       ▼
    ┌─────────────────┐    ┌─────────────────┐
    │ No Phase Reset  │    │ RESET TO PHASE 1│
    │ (already Phase 1)│    │ ⚠️ CRITICAL     │
    └─────────────────┘    └─────────────────┘
```

---

### 5.7 Database State Examples

#### Scenario 1: Phase Reset (Transition Bet Cancelled)

**Before Bet:**
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 10.00        | 100.00      | 1             | active | 110.00
```

**After Bet (Phase Transition):**
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 0.00         | 95.00       | 2             | active | 95.00
                                                          ↑ Transitioned

transactions:
id           | type      | amount | freeze_amount | bonus_amount | round_id   | balance_before | balance_after
-------------|-----------|--------|---------------|--------------|------------|----------------|---------------
tx-1         | BonusBet  | 15.00  | 10.00         | 5.00         | round_2020 | 110.00         | 95.00
```

**After Cancel (Phase Reset):**
```sql
bonus_accounts:
id              | user_id  | freeze_money | bonus_money | current_phase | status | total
----------------|----------|--------------|-------------|---------------|--------|-------
bonus-uuid-1    | user-123 | 10.00        | 100.00      | 1             | active | 110.00
                            ↑ Restored     ↑ Restored    ↑ RESET! ⚠️

transactions:
id           | type             | amount | freeze_amount | bonus_amount | round_id   | balance_before | balance_after
-------------|------------------|--------|---------------|--------------|------------|----------------|---------------
tx-1         | BonusBet         | 15.00  | 10.00         | 5.00         | round_2020 | 110.00         | 95.00
tx-2         | CancelBonusBet   | 15.00  | 10.00         | 5.00         | round_2020 | 95.00          | 110.00

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_%
----------------|----------|------------------|-------------|---------------|------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 80.00         | 40.00
                                                              ↑ Rolled back from 95.00

game_rounds:
id              | round_id   | user_id  | bet_amount | status    | cancelled_at
----------------|------------|----------|------------|-----------|------------------
round-uuid-1    | round_2020 | user-123 | 15.00      | cancelled | 2025-10-03 15:30:10
```

---

**Action:** Return idempotent response with original cancel result

#### Key Business Rules Summary:

| Rule | Description | Example |
|------|-------------|---------|
| **Proportional Refund** | Refund exact freeze/bonus split | Bet: 10f+5b → Refund: 10f+5b |
| **Phase Reset Condition** | freeze > 0 AND phase = 2 → Reset to 1 | After refund: 10f, phase 2 → Reset |
| **Wager Rollback** | Subtract bet from wager progress | 95 - 15 = 80 |
| **Round Status** | Mark as 'cancelled', not 'completed' | status = 'cancelled' |
| **Transaction Type** | 'CancelBet' or 'CancelBonusBet' | Matches original bet type |
| **Idempotency** | Multiple calls return same result | Safe to retry |

---

## 6. Bonus Payout Flow - Convert Bonus After Wager Completion

The Bonus Payout Flow handles the conversion of the entire bonus account (freezeMoney + bonusMoney) to the player's real wallet after the wager requirement has been met. This is an automatic process triggered when `totalWagered >= wagerRequirement`.

**Payout Trigger:** When a player completes the wager requirement, the system automatically:
1. Calculates total payout: `freezeMoney + bonusMoney`
2. Transfers the total amount to the player's real wallet (same currency as bonus activation)
3. Creates a `BonusPayout` transaction
4. Deletes the bonus account (status = 'completed')

**Saga Pattern:** This flow uses the **Bonus Payout Saga** (see Architecture Patterns section):
- Bonus Service → Debits bonus account → publishes `BonusPayoutTriggered` event
- Wallet Service → Credits real wallet → publishes `WalletCredited` event
- Bonus Service → Marks bonus COMPLETED → publishes `BonusCompleted` event

**Final Result:** The player receives ALL remaining funds (both freeze and bonus) as real money in their wallet. The bonus lifecycle is complete.

### 6.1 Overview and Business Rules

#### Payout Conditions:

1. **Wager Completed:** `totalWagered >= wagerRequirement`
2. **All Money Transferred:** `freezeMoney + bonusMoney` → real wallet
3. **Automatic Trigger:** Happens immediately after qualifying bet
4. **Bonus Account Deleted:** Marked as 'completed' and cleaned up
5. **One-Time Event:** Cannot be reversed or repeated

#### Payout Formula:

```javascript
payoutAmount = bonusAccount.freezeMoney + bonusAccount.bonusMoney
```

**Example:**
- Requirement: 200 USD
- After bet brings total to 200
- Bonus account: 150 freeze + 100 bonus = 250 USD
- **Payout:** 250 USD to real wallet

---

### 6.2 Wager Tracking

#### How Wager Progress Works:


#### Key Points:

- **Only bets count:** Wins do NOT increase wager progress
- **All phases count:** Bets in Phase 1 and Phase 2 both count
- **Loss or win:** Bet amount counted regardless of outcome
- **Cancelled bets:** Subtracted from wager progress

---

### 6.3 Complete Bonus Payout Flow

#### Sequence Diagram

```mermaid
sequenceDiagram
    participant Browser as 🌐 Browser
    participant GameProvider as 🎰 Game Provider
    participant APIGateway as 🚪 API Gateway
    participant GameSvc as 🎮 Game Integration Service
    participant BonusSvc as 🎁 Bonus Service
    participant WagerSvc as 📊 Wager Service
    participant WalletSvc as 💰 Wallet Service
    participant TransactionSvc as 📝 Transaction Service
    participant NotificationSvc as 📧 Notification Service
    participant DB as 🗄️ PostgreSQL
    participant Redis as 📦 Redis Cache
    participant Kafka as 📨 Kafka

    rect rgb(255, 250, 240)
        Note over Browser,DB: PLAYER PLACES FINAL BET
        Browser->>GameProvider: User clicks "Spin"
        GameProvider->>+APIGateway: POST /api/game/bet<br/>{playerId, amount: 50, roundId}
        APIGateway->>+GameSvc: Forward request

        Note over GameSvc,DB: Standard async bet processing (see Section 3)
        GameSvc->>GameSvc: Create round → Publish BetPlaced event
        GameSvc-->>-APIGateway: 202 Accepted
        APIGateway-->>-GameProvider: 202 Accepted
        GameProvider->>Browser: Bet processing...

        Note over Kafka,BonusSvc: Bonus Service consumes BetPlaced event
        Kafka->>+BonusSvc: Consume: BetPlaced

        BonusSvc->>+DB: BEGIN TRANSACTION (Bonus DB)
        DB-->>-BonusSvc: TX started

        BonusSvc->>BonusSvc: Deduct from account<br/>(Phase 1 or Phase 2 logic)

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET freeze_money/bonus_money = ...
        DB-->>-BonusSvc: Account updated

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET total_wagered = total_wagered + 50,<br/>last_bet_at = NOW()
        DB-->>-BonusSvc: Updated: 170 → 220

        BonusSvc->>+DB: SELECT * FROM wager_progress<br/>WHERE user_id = ?
        DB-->>-BonusSvc: {totalWagered: 220,<br/>requirement: 200}

        BonusSvc->>BonusSvc: Check wager:<br/>220 >= 200 ✓<br/>→ WAGER COMPLETED! 🎉

        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusDebited')
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Bet committed
    end

    rect rgb(240, 255, 240)
        Note over BonusSvc,Kafka: BONUS SERVICE DEBITS BONUS ACCOUNT (SAGA STEP 1)

        BonusSvc->>+DB: BEGIN TRANSACTION (Bonus DB)
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: SELECT * FROM bonus_accounts<br/>WHERE user_id = ?<br/>AND status = 'active'<br/>FOR UPDATE
        DB-->>-BonusSvc: {id: 'bonus-uuid-1',<br/>freeze: 150, bonus: 100,<br/>currency: 'USD',<br/>original_deposit: 100}

        BonusSvc->>BonusSvc: Calculate payout:<br/>150 (freeze) + 100 (bonus) = 250 USD

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET freeze_money = 0,<br/>bonus_money = 0,<br/>payout_amount = 250,<br/>updated_at = NOW()<br/>WHERE id = ?
        DB-->>-BonusSvc: Bonus account zeroed

        Note over BonusSvc,DB: Transactional Outbox Pattern
        BonusSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'BonusPayoutTriggered',<br/>payload: {userId, amount: 250,<br/>bonusAccountId: 'bonus-uuid-1',<br/>currency: 'USD', freezeAmount: 150,<br/>bonusAmount: 100, originalDeposit: 100})
        DB-->>-BonusSvc: Event stored

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        Note over BonusSvc,Kafka: Outbox Poller publishes event
        BonusSvc->>+Kafka: Publish: BonusPayoutTriggered<br/>Topic: bonus-events
        Kafka-->>-BonusSvc: Published
    end

    rect rgb(245, 255, 245)
        Note over Kafka,WalletSvc: WALLET SERVICE CREDITS REAL WALLET (SAGA STEP 2)
        Kafka->>+WalletSvc: Consume: BonusPayoutTriggered<br/>from bonus-events

        WalletSvc->>+DB: BEGIN TRANSACTION (Wallet DB)
        DB-->>-WalletSvc: TX started

        WalletSvc->>+DB: SELECT * FROM wallets<br/>WHERE user_id = ?<br/>AND currency = 'USD'<br/>AND wallet_type = 'fiat'<br/>FOR UPDATE
        DB-->>-WalletSvc: {balance: 100, wallet_id}

        WalletSvc->>+DB: UPDATE wallets<br/>SET balance = balance + 250,<br/>updated_at = NOW()<br/>WHERE id = ?
        DB-->>-WalletSvc: Updated: 100 → 350

        Note over WalletSvc,DB: Transactional Outbox Pattern
        WalletSvc->>+DB: INSERT INTO outbox_events<br/>(event_type: 'WalletCredited',<br/>payload: {userId, amount: 250, walletId,<br/>bonusAccountId: 'bonus-uuid-1',<br/>currency: 'USD',<br/>balanceBefore: 100, balanceAfter: 350})
        DB-->>-WalletSvc: Event stored

        WalletSvc->>+DB: COMMIT TRANSACTION
        DB-->>-WalletSvc: Committed

        WalletSvc->>+Redis: DEL wallets:userId
        Redis-->>-WalletSvc: Cache invalidated

        Note over WalletSvc,Kafka: Outbox Poller publishes event
        WalletSvc->>+Kafka: Publish: WalletCredited<br/>Topic: wallet-events
        Kafka-->>-WalletSvc: Published
    end

    rect rgb(250, 245, 255)
        Note over Kafka,TransactionSvc: TRANSACTION SERVICE CREATES BONUSPAYOUT
        Kafka->>+TransactionSvc: Consume: WalletCredited<br/>from wallet-events<br/>(filter: bonusAccountId != null)

        TransactionSvc->>+DB: BEGIN TRANSACTION (Transaction DB)
        DB-->>-TransactionSvc: TX started

        TransactionSvc->>+DB: INSERT INTO transactions<br/>(type: 'BonusPayout',<br/>amount: 250, currency: 'USD',<br/>user_id, wallet_id, bonus_account_id,<br/>balance_before: 100, balance_after: 350,<br/>status: 'completed')
        DB-->>-TransactionSvc: BonusPayout transaction created

        TransactionSvc->>+DB: COMMIT TRANSACTION
        DB-->>-TransactionSvc: Committed
    end

    rect rgb(240, 255, 240)
        Note over Kafka,BonusSvc: BONUS SERVICE COMPLETES BONUS
        Kafka->>+BonusSvc: Consume: WalletCredited<br/>from wallet-events<br/>(filter: bonusAccountId != null)

        BonusSvc->>+DB: BEGIN TRANSACTION
        DB-->>-BonusSvc: TX started

        BonusSvc->>+DB: UPDATE bonus_accounts<br/>SET status = 'completed',<br/>completed_at = NOW()<br/>WHERE id = ?
        DB-->>-BonusSvc: Bonus completed

        BonusSvc->>+DB: UPDATE wager_progress<br/>SET completed_at = NOW()<br/>WHERE bonus_account_id = ?
        DB-->>-BonusSvc: Wager completed

        BonusSvc->>+DB: COMMIT TRANSACTION
        DB-->>-BonusSvc: Committed successfully

        BonusSvc->>+Redis: DEL bonus:userId
        Redis-->>-BonusSvc: Cache invalidated

        BonusSvc-->>-WagerSvc: Payout completed: 250 USD
    end

    rect rgb(240, 245, 255)
        Note over BonusSvc,Kafka: NOTIFICATIONS & EVENTS
        BonusSvc->>+Kafka: Publish: bonus.completed<br/>{userId, payoutAmount: 250,<br/>originalDeposit: 100,<br/>totalWagered: 220,<br/>currency: 'USD'}
        Kafka-->>-BonusSvc: Published

        Kafka->>+NotificationSvc: Consume: bonus.completed
        NotificationSvc->>NotificationSvc: Send email:<br/>"Congratulations! Bonus unlocked!<br/>250 USD added to your wallet"
        NotificationSvc->>NotificationSvc: Send push notification
        NotificationSvc->>NotificationSvc: Send in-app message
        NotificationSvc-->>-Kafka: Notifications sent

        Kafka->>Analytics: Consume event
        Note over Analytics: Track:<br/>- Bonus completion rate<br/>- Average completion time<br/>- Profit/loss per bonus
    end

    rect rgb(255, 245, 250)
        Note over Browser,GameProvider: USER NOTIFICATION
        Browser->>+APIGateway: GET /api/v1/wallets<br/>(polling or WebSocket)
        APIGateway->>+WalletSvc: getWallets(userId)
        WalletSvc->>+DB: SELECT * FROM wallets<br/>WHERE user_id = ?
        DB-->>-WalletSvc: Wallets with new balance
        WalletSvc-->>-APIGateway: [{fiat: 350, ...}]
        APIGateway-->>-Browser: Wallets data

        Browser->>Browser: Display popup:<br/>"🎉 BONUS UNLOCKED!<br/>250 USD added to your wallet<br/>New balance: 350 USD"

        Note over Browser: User celebrates!<br/>Can now withdraw funds
    end
```

#### Step-by-Step Explanation:

**Part 1: Final Bet Placement (Steps 1-8)**

1. **User places bet:** Player clicks "Spin" for \$50 bet
2. **Game Service** creates round and publishes `BetPlaced` event (see Section 3 for details)
3. **API returns 202 Accepted** immediately (async processing)
4. **Bonus Service consumes** `BetPlaced` event from Kafka
5. **Standard bet processing:** Bet goes through normal Phase 1 or Phase 2 logic
6. **Balance deducted:** Account updated based on current phase
7. **Wager incremented:**
   - Current wager: 170 USD
   - Bet amount: +50 USD
   - New wager: 220 USD
8. **Wager check:**
   - totalWagered: 220
   - requirement: 200
   - **220 >= 200 ✓ WAGER COMPLETED!**
9. **Bet transaction committed:** Bonus Service publishes `BonusDebited` event via Outbox

**Part 2: Bonus Payout Saga - Step 1: Debit Bonus Account (Steps 9-17)**

10. **Bonus Service detects wager completion** (220 >= 200)
11. Starts new transaction in Bonus DB
12. Queries bonus account with row lock:
    - id: bonus-uuid-1
    - freeze_money: 150 USD
    - bonus_money: 100 USD
    - currency: USD
    - original_deposit: 100 USD
    - status: 'active'

13. **Calculate total payout:**
    ```
    Payout = freezeMoney + bonusMoney
    Payout = 150 + 100 = 250 USD
    ```

14. **Zero out bonus account:**
    ```sql
    UPDATE bonus_accounts
    SET freeze_money = 0, bonus_money = 0, payout_amount = 250
    WHERE id = 'bonus-uuid-1'
    ```
    - This prevents double-payout if saga retries

15. **Transactional Outbox:** Insert `BonusPayoutTriggered` event
    - Payload: {userId, amount: 250, bonusAccountId, currency, freezeAmount: 150, bonusAmount: 100}

16. **Commit transaction** atomically with outbox event

17. **Invalidate cache:** Redis key `bonus:userId` deleted

18. **Outbox Poller** publishes `BonusPayoutTriggered` event to Kafka topic: `bonus-events`

**Part 3: Bonus Payout Saga - Step 2: Credit Wallet (Steps 18-25)**

19. **Wallet Service consumes** `BonusPayoutTriggered` event from Kafka
20. Starts transaction in Wallet DB
21. Queries user's fiat wallet with row lock:
    - wallet_id: user's fiat wallet
    - balance: 100 USD
    - currency: 'USD'
    - wallet_type: 'fiat'

22. **Updates wallet balance:**
    ```sql
    UPDATE wallets SET balance = balance + 250 WHERE id = ?
    ```
    - New balance: 100 + 250 = **350 USD**

23. **Transactional Outbox:** Insert `WalletCredited` event
    - Payload: {userId, amount: 250, walletId, bonusAccountId, balanceBefore: 100, balanceAfter: 350}

24. **Commit transaction** atomically with outbox event

25. **Invalidate wallet cache:** Redis key `wallets:userId` deleted

26. **Outbox Poller** publishes `WalletCredited` event to Kafka topic: `wallet-events`

**Part 4: Transaction Service Creates BonusPayout Record (Steps 26-28)**

27. **Transaction Service consumes** `WalletCredited` event (filters where bonusAccountId != null)
28. Creates `BonusPayout` transaction record:
    - type: 'BonusPayout'
    - amount: 250 USD
    - wallet_id: user's fiat wallet
    - bonus_account_id: bonus account ID
    - balance_before: 100
    - balance_after: 350
    - status: 'completed'

**Part 5: Bonus Service Marks Bonus Complete (Steps 29-32)**

29. **Bonus Service consumes** `WalletCredited` event (filters where bonusAccountId != null)
30. Updates bonus account:
    - status: 'active' → **'completed'**
    - completed_at: NOW()
31. Updates wager progress:
    - completed_at: NOW()
32. Publishes `bonus.completed` event for notifications

**Part 6: Notifications & Events (Steps 33-35)**

33. **Kafka event published:**
    - Topic: `bonus.completed`
    - Data:
      - userId
      - payoutAmount: 250 USD
      - originalDeposit: 100 USD
      - totalWagered: 220 USD
      - currency: USD
      - completionTime

34. **Notification Service consumes event:**
    - **Email:** "Congratulations! Bonus unlocked! 250 USD added to your wallet"
    - **Push notification:** "🎉 Bonus Complete! +250 USD"
    - **In-app message:** Modal popup with celebration

35. **Analytics consumes event:**
    - Track bonus completion rate
    - Calculate average completion time
    - Analyze profit/loss per bonus campaign
    - Player retention metrics

**Part 7: User Notification (Steps 36-39)**

36. **Browser polls or receives WebSocket:**
    - GET /api/v1/wallets
    - Or WebSocket push notification

37. **Query wallets:** Retrieve updated wallet balances

38. **Return wallet data:**
    - Fiat wallet: **350 USD** (was 100)
    - Crypto wallet: unchanged

39. **Display celebration popup:**
    ```
    🎉 BONUS UNLOCKED!

    Your bonus has been converted to real money!

    Payout: 250 USD
    New Balance: 350 USD

    You can now withdraw your funds anytime!

    [View Wallet] [Continue Playing]
    ```

40. **User celebrates:** Visual/audio effects, confetti animation
---

### 6.4 Payout Calculation Examples

#### Example 1: More Winnings Than Expected

```
Initial bonus: 100 freeze + 100 bonus = 200 USD
Wager requirement: 200 USD

After playing:
- Total wagered: 220 USD (requirement met ✓)
- Current balance: 150 freeze + 100 bonus = 250 USD
- Player won 50 USD net

Payout: 250 USD → Real wallet
Player gets to keep all winnings!
```

#### Example 2: Less Than Original

```
Initial bonus: 100 freeze + 100 bonus = 200 USD
Wager requirement: 200 USD

After playing:
- Total wagered: 200 USD (requirement met ✓)
- Current balance: 50 freeze + 80 bonus = 130 USD
- Player lost 70 USD net

Payout: 130 USD → Real wallet
Player still gets the remaining amount
```

#### Example 3: Big Win

```
Initial bonus: 100 freeze + 100 bonus = 200 USD
Wager requirement: 200 USD

After playing:
- Total wagered: 200 USD (requirement met ✓)
- Current balance: 300 freeze + 200 bonus = 500 USD
- Player won 300 USD net

Payout: 500 USD → Real wallet
Player keeps all 500 USD!
```

**Key Point:** Payout is TOTAL balance, not just original deposit or bonus. Player keeps all winnings!

---

### 6.5 Database State Before & After Payout

#### Before Payout (Wager at 220/200):

```sql
bonus_accounts:
id              | user_id  | currency | freeze_money | bonus_money | original_deposit | wager_requirement | current_phase | status | activated_at        | expires_at          | completed_at
----------------|----------|----------|--------------|-------------|------------------|-------------------|---------------|--------|---------------------|---------------------|-------------
bonus-uuid-1    | user-123 | USD      | 150.00       | 100.00      | 100.00           | 200.00            | 1             | active | 2025-10-01 14:00:00 | 2025-10-08 14:00:00 | NULL

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_% | started_at          | last_bet_at         | completed_at
----------------|----------|------------------|-------------|---------------|------------|---------------------|---------------------|-------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 220.00        | 110.00     | 2025-10-01 14:00:00 | 2025-10-03 15:30:00 | NULL

wallets:
id              | user_id  | wallet_type | currency | balance | updated_at
----------------|----------|-------------|----------|---------|------------------
wallet-uuid-1   | user-123 | fiat        | USD      | 100.00  | 2025-10-01 14:00:00
```

#### After Payout:

```sql
bonus_accounts:
id              | user_id  | currency | freeze_money | bonus_money | original_deposit | wager_requirement | current_phase | status    | activated_at        | expires_at          | completed_at
----------------|----------|----------|--------------|-------------|------------------|-------------------|---------------|-----------|---------------------|---------------------|------------------
bonus-uuid-1    | user-123 | USD      | 150.00       | 100.00      | 100.00           | 200.00            | 1             | completed | 2025-10-01 14:00:00 | 2025-10-08 14:00:00 | 2025-10-03 15:30:15
                                                                                                                             ↑ Changed                                                 ↑ Set

wager_progress:
id              | user_id  | bonus_account_id | requirement | total_wagered | progress_% | started_at          | last_bet_at         | completed_at
----------------|----------|------------------|-------------|---------------|------------|---------------------|---------------------|------------------
wager-uuid-1    | user-123 | bonus-uuid-1     | 200.00      | 220.00        | 110.00     | 2025-10-01 14:00:00 | 2025-10-03 15:30:00 | 2025-10-03 15:30:15
                                                                                                                                         ↑ Set

wallets:
id              | user_id  | wallet_type | currency | balance | updated_at
----------------|----------|-------------|----------|---------|------------------
wallet-uuid-1   | user-123 | fiat        | USD      | 350.00  | 2025-10-03 15:30:15
                                                      ↑ +250

transactions:
id              | user_id  | transaction_type | amount | currency | wallet_id     | bonus_account_id | status    | created_at
----------------|----------|------------------|--------|----------|---------------|------------------|-----------|------------------
tx-payout-1     | user-123 | BonusPayout      | 250.00 | USD      | wallet-uuid-1 | bonus-uuid-1     | completed | 2025-10-03 15:30:15
```

**Audit Trail:** Bonus account and wager progress preserved for historical data

---

#### Payout vs Cancel Bonus Comparison

| Aspect | Bonus Payout | Cancel Bonus |
|--------|--------------|--------------|
| **Trigger** | Wager completed | Player initiated |
| **Condition** | totalWagered >= requirement | Player choice anytime |
| **Amount** | freeze + bonus (ALL) | MIN(freeze, deposit) |
| **Transaction** | 'BonusPayout' | None (just transfer) |
| **Bonus Status** | 'completed' | 'cancelled' |
| **Result** | All money to real wallet | Partial refund |
| **Example** | 150f + 100b = 250 → 250 | 150f + 100b = 100 refund |

**Key Difference:** Payout gives ALL money, Cancel gives only MIN(freeze, original deposit)

---

## Conclusion

This comprehensive documentation covers all major flows in the casino system:

1. **User Login & Game Launch:** Complete authentication and game initialization flow
2. **First Deposit & Bonus Activation:** Payment processing and automatic bonus setup
3. **Bet Flow - Phase 1:** Playing with deposited funds (freezeMoney)
4. **Bet Flow - Phase 2:** Playing with bonus funds (bonusMoney)
5. **Cancel Round Flow:** Error handling and refund logic with phase reset support
6. **Bonus Payout Flow:** Automatic conversion of bonus to real money on wager completion

Each flow includes detailed Mermaid diagrams and step-by-step explanations, making it easy for developers, QA engineers, product managers, and stakeholders to understand the system's behavior.

### Key Design Principles

1. **Idempotency:** All game provider API calls are idempotent (safe to retry)
2. **ACID Transactions:** Database operations use SERIALIZABLE isolation with row locking
3. **Cache-Aside Pattern:** Redis caching with explicit invalidation on updates
4. **Event-Driven Architecture:** Kafka for async notifications and analytics
5. **Separation of Concerns:** Microservices for scalability and maintainability
6. **Audit Trail:** Complete transaction history with balance tracking
7. **Two-Phase Bonus System:** Fair and transparent bonus mechanics

### Performance Characteristics

- **Bet/Win latency:** <150ms (p95)
- **Cache hit rate:** >95%
- **Database isolation:** SERIALIZABLE (highest level)
- **Throughput:** 1000+ RPS per service instance
- **Scalability:** Horizontal scaling with stateless services

### Next Steps

For additional flows and edge cases, refer to:
- Cancel Round Flow
- Bonus Payout Flow
- Wager Completion Flow
- Error Handling & Retry Logic
- Fraud Detection & Prevention

---

**Document Version:** 1.0
**Last Updated:** 2025-10-11
**Author:** Vladyslav Shevchenko  (https://www.linkedin.com/in/vladyslav-shevchenko-ua/)