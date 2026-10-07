# Historical Feature Evolution: 55-Feature to 57-Feature Pipeline

**Document Identifier**: `DOC-PHASE-6-3S-FEATURE-EVOLUTION`  
**Parent Phase**: `PHASE-6-3S`  
**Canonical Pipeline Hash**: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`

---

## 1. Timeline of Feature Pipeline Evolution

```text
========================================================================================
[Phase 1-13]: 55-Feature Baseline Pipeline
Pipeline Hash: f4891c1b2172b8e024b176cd221cf33c8b5e006acd567d95f2768cb7bf72384e
----------------------------------------------------------------------------------------
- Excluded per-stock options PCR features.
- Tracked only index-level options PCR (nifty_pcr_oi, banknifty_pcr_oi).
- Multi-year datasets generated during this era (e.g. dataset_ETERNAL.NS_95138f428631,
  dataset_JIOFIN.NS_0d2db96d5965, dataset_MAXHEALTH.NS_6687bf1b01c5) contained
  exactly 55 features and 1,155 / 667 sessions.
========================================================================================
                                      ↓
Commit 35d5ac3e: "Added a new feature of per stock pcr data"
----------------------------------------------------------------------------------------
- Added stock_pcr_oi and stock_pcr_chg_5d to feature engineering and trainer.
- trainer.py updated required_columns to include stock_pcr_oi and stock_pcr_chg_5d.
- trainer.py executed df = df.dropna(subset=required_columns).
- For stocks with partial F&O history (ETERNAL.NS, JIOFIN.NS, MAXHEALTH.NS), all sessions
  prior to late 2024 / early 2025 were dropped, collapsing total rows from 1,150+ to 217-301.
========================================================================================
                                      ↓
Commits 5b7ce3b9 through c80c5e1e: Stock PCR Coverage Audits & Retraining Experiments
----------------------------------------------------------------------------------------
- stock_pcr_coverage_2021-09-22_2026-08-11.csv classified ETERNAL, JIOFIN, and MAXHEALTH
  as "LOW_COVERAGE" with "LIMITED" feature usability (<33% historical coverage).
- Gating experiments (scripts/diagnose_stock_pcr_gating.py) confirmed that cold-start
  stocks suffer from sample starvation under PCR requirement.
========================================================================================
                                      ↓
Phase 14 & 15 Migrations: Pipeline Hash Hardening & Registry Reconciliation
Pipeline Hash Frozen: f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862
----------------------------------------------------------------------------------------
- Canonical V1 feature set formally locked to exactly 57 features (55 base + 2 stock PCR).
- Active models for ETERNAL.NS (34153fbfa3c3: 311 rows), JIOFIN.NS (9bf5c9ecc22f: 395 rows),
  and MAXHEALTH.NS (ce15b79a513d: 395 rows) were frozen in model_registry as active.
- Multi-year 55-feature datasets (95138f428631, etc.) were retained on disk but superseded
  by active model pointers.
========================================================================================
                                      ↓
Phase 6.3 / 6.3R Audit Findings
----------------------------------------------------------------------------------------
- Phase 6.3 identified sample insufficiency (301-385 rows < 400 minimum threshold).
- Phase 6.3R attempted to resolve the multi-year datasets, but discovered they contain 55
  features and lack the 2 stock PCR features.
- Phase 6.3S proved that options contracts for JIOFIN and MAXHEALTH did not exist on the NSE
  prior to November 29, 2024, making backward reconstruction from exchange data impossible.
========================================================================================
```

---

## 2. Parity Comparison Table

| Attribute | Legacy V1 Baseline (Pre-PCR) | Canonical V1 (Current Frozen) | Candidate Full Parquet on Disk |
| :--- | :---: | :---: | :---: |
| Feature Count | 55 | 57 | 55 |
| Has `stock_pcr_oi` | No | Yes | No |
| Has `stock_pcr_chg_5d` | No | Yes | No |
| Pipeline Hash | `f4891c1b...` | `f0fa3983...` | `f4891c1b...` (Legacy Schema) |
| Row Count (ETERNAL) | 1,155 | 311 (Truncated) | 1,155 |
| Row Count (JIOFIN) | 667 | 395 (Truncated) | 667 |
| Row Count (MAXHEALTH) | 1,155 | 395 (Truncated) | 1,155 |
| Canonical V1 Compatibility | Incompatible (55/57) | Incompatible (Row Count) | Incompatible (55/57) |
