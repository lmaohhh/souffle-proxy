"""
tests/e2e - Comprehensive Opaque-Box E2E Test Suite for souffle_proxy
=====================================================================
Covers 4 tiers:
- Tier 1: Feature Coverage (F1 to F18, >=5 tests per feature)
- Tier 2: Boundary & Corner Cases (empty bodies, 256KB+ Zstandard, >40s pauses, resets)
- Tier 3: Cross-Feature Combinations (Zstandard + SSE + CoT, H3 + failover, overrides)
- Tier 4: Real-World Application Scenarios (multi-turn reasoning, bursts, long think)
"""
