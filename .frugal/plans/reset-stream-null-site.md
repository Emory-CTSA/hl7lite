# ISS-535: reset_stream / reset_adt_state on a non-site extractor

`ParsePlanExtractor::reset_stream` and `reset_adt_state` use `site_` unchecked; it is null on an extractor built without a
site. Fix: both return early when `site_` is null. Regression test: a ctest calls both on a non-site extractor.

## Scope
- `core/parse/extract_site.cpp`
- `eval/tests/core/extract_test.cpp`

## Trace map
- REQ-079 (visit_to_bed) > ISS-535 (bug)
