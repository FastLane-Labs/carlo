# Carlo Documentation

[← Back to README](../README.md)

Start at the top if you are new to Carlo, Monte, or Moose, or jump directly to the reference you need:

| Document | Question It Answers | Audience |
| --- | --- | --- |
| **[`HOW_IT_WORKS.md`](./HOW_IT_WORKS.md)** | How do Monte, Carlo, PropAMM, and Moose work together on one trade? | Beginner *(start here)* |
| **[`../examples/monte_custom_policy/README.md`](../examples/monte_custom_policy/README.md)** | How can I understand and modify my first quoting rule? | Beginner |
| **[`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md)** | Which Rust hook or adapter should I replace to build my idea? | Strategy developer |
| **[`RISK_MODEL.md`](./RISK_MODEL.md)** | Exactly how are swap quotes, spreads, Kelly skew, caps, and wrappers calculated? | Quantitative developer |
| **[`MODULES.md`](./MODULES.md)** | How does `EngineCore` process events, execute txs, and expose Prometheus metrics? | Rust developer |
| **[`CHAIN_FEED.md`](./CHAIN_FEED.md)** | How do I run on HTTP RPC vs. plug in a Monad execution-events feed? | Integrator |
| **[`VENUES.md`](./VENUES.md)** | How do I model external DEX/CLOB pools in `VenueStore`, filter logs, and recover from rollbacks? | Strategy / integrator |
| **[`CLI_AND_OPERATIONS.md`](./CLI_AND_OPERATIONS.md)** | How do I run diagnostics, check configs, and operate or pause a pool? | Operator *(advanced)* |
| **[`TAKER_SECURITY.md`](./TAKER_SECURITY.md)** | What custody rules apply before setting `PropAMM.takerContract`? | Contract / security |
| **[`CONTRACT_ARCHITECTURE.md`](./CONTRACT_ARCHITECTURE.md)** | How do `PropAMMFactory`, `PropAMMBeacon`, roles, and reentrancy guards work? | Contract / security |
| **[`STORAGE_LAYOUT.md`](./STORAGE_LAYOUT.md)** | What is the exact MIP-8 Page 0 storage layout and Wire v9 format? | Auditor / indexer |
