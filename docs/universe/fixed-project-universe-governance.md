# FIXED PROJECT UNIVERSE GOVERNANCE SPECIFICATION

**Document Version:** 1.0  
**Phase ID:** `PHASE-6.3G`  
**Universe ID:** `PROJECT_UNIVERSE_V1`  
**Status:** **FROZEN**  
**Canonical Membership Count:** **51**  
**Canonical Membership Hash:** `658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011`  

---

## 1. Executive Purpose & Governance Rationale

This document establishes the authoritative governance charter for the **Fixed Project Universe** (`PROJECT_UNIVERSE_V1`) governing the Stock Recommendation System V2 Machine Learning pipeline.

Phase 6.3U revealed that the legacy system conflated dynamic benchmark tracking with a static 51-stock list. Attempting to treat this fixed list as an authentic, historical Nifty 50 index introduced confirmed survivorship bias and unhandled lifecycle edge cases (e.g. recent entrants lacking historical options data or required post-inclusion tenure).

To establish an honest, reproducible, and robust ML contract:
> **The V2 system intentionally operates on a frozen, versioned Fixed Project Universe (`PROJECT_UNIVERSE_V1`) rather than claiming to mirror historical or dynamic Nifty 50 constituency.**

---

## 2. What the Fixed Project Universe Is and Is NOT

### 2.1 What It IS
- **A Curated Research & Production Scope**: A governed pool of 51 liquid, large-cap Indian equities derived from the historical scope established in the repository.
- **An Explicit Single Asset Modeling Universe**: Each of the 51 stocks is modeled as an individual financial asset across its available historical data.
- **A Frozen, Reproducible Contract**: Guaranteed deterministic composition (`membership_count = 51`), canonical sorting, and SHA-256 cryptographic sealing.

### 2.2 What It IS NOT
- **NOT Historical Nifty 50**: It does not claim that these 51 companies were members of the Nifty 50 benchmark during 2021, 2022, 2023, 2024, or 2025.
- **NOT Live/Dynamic Nifty 50**: It is not automatically synchronized with semi-annual NSE index rebalancings.
- **NOT an Index Fund / ETF Mimic**: The system does not calculate index level returns or attempt portfolio replication of the Nifty 50 index.

---

## 3. Universe Identity & Formal Specification

```json
{
  "universe_id": "PROJECT_UNIVERSE_V1",
  "universe_type": "FIXED_PROJECT",
  "version": 1,
  "status": "FROZEN",
  "membership_count": 51,
  "membership_hash": "658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011",
  "created_at": "2026-06-18T16:39:02+05:30",
  "frozen_at": "2026-10-07T08:30:00Z",
  "source_lineage": "Curated large-cap universe derived from repository 51-stock scope established in commit 60d66e29.",
  "description": "Frozen V2 Fixed Project Universe. Explicitly decoupled from historical and live Nifty 50 constituency."
}
```

### Frozen Member List (Alphabetically Canonical, Exactly 51 Tickers):
1. `ADANIENT.NS`
2. `ADANIPORTS.NS`
3. `APOLLOHOSP.NS`
4. `ASIANPAINT.NS`
5. `AXISBANK.NS`
6. `BAJAJ-AUTO.NS`
7. `BAJAJFINSV.NS`
8. `BAJFINANCE.NS`
9. `BEL.NS`
10. `BHARTIARTL.NS`
11. `BRITANNIA.NS`
12. `CIPLA.NS`
13. `COALINDIA.NS`
14. `DRREDDY.NS`
15. `EICHERMOT.NS`
16. `ETERNAL.NS`
17. `GRASIM.NS`
18. `HCLTECH.NS`
19. `HDFCBANK.NS`
20. `HDFCLIFE.NS`
21. `HEROMOTOCO.NS`
22. `HINDALCO.NS`
23. `HINDUNILVR.NS`
24. `ICICIBANK.NS`
25. `INDIGO.NS`
26. `INFY.NS`
27. `ITC.NS`
28. `JIOFIN.NS`
29. `JSWSTEEL.NS`
30. `KOTAKBANK.NS`
31. `LT.NS`
32. `M&M.NS`
33. `MARUTI.NS`
34. `MAXHEALTH.NS`
35. `NESTLEIND.NS`
36. `NTPC.NS`
37. `ONGC.NS`
38. `POWERGRID.NS`
39. `RELIANCE.NS`
40. `SBILIFE.NS`
41. `SBIN.NS`
42. `SHRIRAMFIN.NS`
43. `SUNPHARMA.NS`
44. `TATACONSUM.NS`
45. `TATASTEEL.NS`
46. `TCS.NS`
47. `TECHM.NS`
48. `TITAN.NS`
49. `TRENT.NS`
50. `ULTRACEMCO.NS`
51. `WIPRO.NS`

---

## 4. Governance & Mutation Rules

To protect production integrity and research reproducibility:

### Rule 1: Zero In-Place Mutation
Under no circumstances may `PROJECT_UNIVERSE_V1` be modified in place. Adding, removing, or renaming a ticker within `PROJECT_UNIVERSE_V1` is strictly forbidden.

### Rule 2: Explicit Versioning for Scope Evolution
If project leadership decides to add new equities (e.g. `BSE.NS`), restore Tata Motors (`TMPV.NS`), or retire constituents (e.g. `HEROMOTOCO.NS`, `WIPRO.NS`):
- A new universe specification MUST be minted: `PROJECT_UNIVERSE_V2`.
- `PROJECT_UNIVERSE_V2` will possess an independent version number, freeze date, and SHA-256 membership hash.
- All historical models, prediction cohorts, and evaluations generated under `PROJECT_UNIVERSE_V1` remain permanently intact.

### Rule 3: Decoupling of Model Lifecycle from Universe Membership
Universe membership defines **eligibility**, not **deployment state**:
- A ticker exiting the universe does NOT cause model deletion or registry mutation.
- A ticker entering a new universe version does NOT become production-active without independent candidate training, evaluation, and explicit promotion.

### Rule 4: Historical Cohort Immutability
Daily prediction cohorts generated under `PROJECT_UNIVERSE_V1` permanently record the universe snapshot ID and hash. Retroactive modification of past cohort composition is prohibited.

---

## 5. Relationship to Nifty 50 and Future Migration

1. **Source Lineage**: The 51 stocks were originally chosen because they represent major components of the Nifty 50 ecosystem. Nifty 50 serves as the benchmark lineage, not the runtime membership arbiter.
2. **Future Point-in-Time Nifty 50 Transition**: In a future phase, a dynamic `NIFTY50_PIT_V1` provider may be introduced. Because the universe abstraction encapsulates membership resolution behind `UniverseProvider.get_members()`, transitioning to a point-in-time universe will occur via configuration without rewriting downstream ML trainer, inference, cohort, or settlement contracts.
