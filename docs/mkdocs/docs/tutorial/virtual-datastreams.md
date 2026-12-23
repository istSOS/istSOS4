# Virtual Datastreams

Create a Datastream with its own units, Thing, Sensor, and ObservedProperty. Put the definition in `properties.virtual` on creation. Read the derived values through `/v1.1/Datastreams(id)/Observations`.

## Definition

| Field | Meaning |
| --- | --- |
| `sources` | A required array of 1–8 source objects. Each has an `alias` and a positive integer `datastreamId` of an accessible physical Datastream. Aliases are unique and case-sensitive. |
| `expressions` | A required array of 1–8 objects with an `expression` string and optional `validFrom` and `validTo` bounds. Expression windows must be disjoint. |
| `variables` | An optional object with a nonempty `rows` array and optional `selector`. |
| `resultPrecision` | Optional non-negative integer decimal places for the final valid result. |

Each variable row has a required `values` object and may contain `validFrom`, `validTo`, `lower`, and `upper`. Each row defines the same variable names. Values must be finite JSON numbers. Source aliases and variable names use 1–32 ASCII letters, digits or underscores, starting with a letter or underscore. Avoid Python keywords, source alias collisions, `pi`, `e` and the supported function names.

Time bounds use offset-aware ISO 8601 timestamps. Expression and variable windows both use the start of an Observation's phenomenon time. The start is inclusive and the end exclusive. Numeric bounds also include `lower` and exclude `upper`. Omitted or null bounds are unbounded. Gaps are allowed and empty or reversed intervals are rejected.

The optional selector is a single physical source alias from `sources`. With a selector, finite numeric source results qualify for selection even when both numeric bounds are open. Without a selector, leave numeric bounds omitted or null. Both time and numeric conditions must match the same row. Rows may overlap on one axis if they are disjoint on the other. At most one row can match, regardless of configuration order.

Formulas use numeric operators, comparisons, Boolean conditions, the conditional form `A if condition else B`, the constants `pi` and `e`, and supported functions `abs`, `sqrt`, `exp`, `log`, `log10`, `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `min`, `max`, and `mean`. A formula can use sources and variables together. An inactive branch can skip an unavailable variable. Existing expression limits are 1,024 characters, 16 AST levels, 64 AST nodes per expression and 128 nodes across all expressions.

### Static calibration

```json
{
  "virtual": {
    "sources": [{"alias": "X", "datastreamId": 2}],
    "expressions": [{"expression": "gain * X + offset"}],
    "variables": {"rows": [{"values": {"gain": 1.025, "offset": -0.18}}]}
  }
}
```

### Historical calibration

```json
{
  "virtual": {
    "sources": [{"alias": "X", "datastreamId": 2}],
    "expressions": [{"expression": "gain * X + offset"}],
    "variables": {
      "rows": [
        {"validTo": "2025-06-01T00:00:00+02:00", "values": {"gain": 1.025, "offset": -0.18}},
        {"validFrom": "2025-06-01T00:00:00+02:00", "values": {"gain": 0.997, "offset": 0.04}}
      ]
    }
  }
}
```

### Rating curve

```json
{
  "virtual": {
    "sources": [{"alias": "H", "datastreamId": 2}],
    "expressions": [{"expression": "A * (H - B)**C + K"}],
    "resultPrecision": 4,
    "variables": {
      "selector": "H",
      "rows": [
        {
          "validFrom": "2007-01-01T00:00:00+01:00", "validTo": "2031-01-01T00:00:00+01:00",
          "lower": 0, "upper": 0.421, "values": {"A": 1.954, "B": 0, "C": 1.906, "K": 0}
        },
        {
          "validFrom": "2007-01-01T00:00:00+01:00", "validTo": "2031-01-01T00:00:00+01:00",
          "lower": 0.421, "upper": 3, "values": {"A": 12.2, "B": 0.421, "C": 1.78, "K": 0.376}
        }
      ]
    }
  }
}
```

At `H = 0.421` the second row applies. At `H = 3` neither row applies. For a value-only calibration, omit the temporal bounds on numeric segments. For migration from istSOS2 RCV, map `from`, `to`, `low_val` and `up_val` to the row bounds, preserve date offsets, and put the coefficients under `values`. istSOS2 uses `from < t <= to`, so a shared transition instant moves to the new row in istSOS4. Numeric bounds retain the same half-open behavior. Review gaps, offsets, the legacy `H >= B` guard, and four-decimal formatting against your historical export before recomputing stored aggregates.

## Results, quality, and provenance

Rounding applies only to the final valid result. PostgreSQL rounds the round-trip decimal representation of the computed float to the requested precision, with decimal ties away from zero. For example, `2.675` and `-2.675` at precision 2 yield `2.68` and `-2.68`. Source values, variables, and arithmetic intermediates keep their precision. OData and aggregation consume the rounded result.

Invalid results use numeric `-999.9` with numeric `resultQuality: 0`, the packed NoData state with no checks or review. This includes missing required observations, unavailable selectors or rows, missing valid expressions, null results, and arithmetic errors. The sentinel is reserved and bypasses rounding. It cannot enter a formula or selector as a source value. The API retains timestamps from the source union and reports the specific reason in `parameters.virtual.diagnostic`. Query for NoData with `$filter=result eq -999.9 and resultQuality eq 0`.

For valid results, quality is the minimum of the contributor qualities. Missing quality on a contributor yields null quality. A selector used by an active variable contributes even if the formula does not spell out its alias. Its result time also participates in the maximum result time. Valid expressions with no contributing Observation have null quality and result time.

Variable provenance is available in `parameters.virtual.variables`. It contains the matched row's bounds, the selector alias when applicable, and the values actually used. A required lookup that fails returns `variables: null`. A branch with no variable access omits the field. Source details remain in `parameters.virtual.sources` under the caller's permissions. Retrieve only `$select=phenomenonTime,result,resultQuality` to omit provenance.

## Operations

Use bounded time filters such as `lower(phenomenonTime) ge 2026-01-01T00:00:00Z` together with an upper bound. Bounded requests can prune variable rows. Broad computed filters and exact counts evaluate the visible source union, and large offsets can spill sorts to disk. The benchmark scenarios exercise thousands of variable rows. The feature adds no row, variable-name count, or configuration byte cap beyond the existing request and expression safeguards.

The aggregation worker treats the virtual NoData pair as missing even with `ignoreQuality` enabled or a custom `missingValues` list. Physical inputs follow their existing rules. Editing the variables or result precision affects live reads immediately. Use the existing historical recomputation procedure to refresh stored aggregates.

Existing clients and exports that check for null virtual results need to recognize the NoData pair. Editors and GUI forms should round-trip the complete `properties.virtual` object, including fields they do not edit. Install the updated API and worker together. Before rolling back, export definitions using the new fields and restore definitions accepted by the older API. Existing definitions without the new fields still receive the intentional NoData behavior change on the updated API.
