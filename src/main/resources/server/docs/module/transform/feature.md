---
type: Transform Module
title: Feature Transform Module
description: Declarative feature generation for machine learning with built-in leakage checking. Features are declared in four scopes (row, context, sequence, population) against a sources contract that states when each field becomes known (availableAt) and when it reaches the system (ingestionLag); the module derives the availability of every output column, rejects columns that would use information unavailable at prediction time, and shifts history windows so late-arriving outcomes are only used once they would really be present. Batch mode; sequence/population features use per-key time-ordered history.
tags: [transform, feature, machine-learning, leakage, batch]
timestamp: 2026-08-23T00:00:00Z
---

# Feature Transform Module

Transform Module that generates machine-learning features from a relation using a declarative
specification. The specification separates **facts** about the input data (the *sources contract*:
field types, when a value becomes known, how late it reaches the system, whether rows get corrected)
from the **intent** (which features to compute, in which scope). From the two, the module derives for
every output column the time at which it is available and checks it against the prediction time, so a
configuration that would leak future information fails at pipeline assembly instead of producing a
model that cannot be served.

Supports:

- **row** scope — expressions, calendar decomposition (optionally cyclical sin/cos), fixed-edge binning,
  categorical crosses, per-value indicators, field equality, residuals against a named baseline, readouts
  of a numeric array field (`type: vector`: slice / diff / normalize, then mean / slope / argmax / polyfit …),
  and the rank dependence of a cell distribution map (`type: dependence`: Kendall / Spearman / corner statistics).
- **context** scope — statistics relative to the rows that co-occur in the same group (rank, z-score,
  share of total, gap to best, percentile, median difference, group size, value counts / ratios, entropy).
- **sequence** scope — per-entity strictly-past history: lag, delta, trend, EWMA (decay by events or
  time), run length, events/days since a predicate last held, count of matching rows, windowed aggregates
  (count / mean / min / max / sum / std / first / last, the shape and series summaries skew / kurt / zeroCross /
  peaks / acf / pacf / ar), two-series regression (cov / corr / beta, rank dependence), the joint variation of
  k series (`covariance`: absorption ratio, effective rank, mean correlation, log determinant) and path summaries
  (the general form `lift` + `summarize`: exponential / Laguerre,
  Fourier and Legendre projections of the window). Windows combine `maxEvents`, `maxAge` and a
  `filter` that can reference the current row through `$self.<field>`.
- **population** scope — expanding-fit encoding: conditional statistics of a target per key set
  (count / share / mean / rate / std / distribution / quantile), optionally windowed and offset by a baseline, with
  **shrinkage** along a generalization lattice (key → parent keys → global, `additive` main effects for
  crosses): fixed or variance-components pseudo-counts, leave-node-out, identity / logit / log scale,
  composed values, per-level deviations and effective sample size. **factorization** machines (fm / fwfm,
  ALS) over categorical fields: pair interaction scores, embeddings, linear predictor. **discretize**: bin
  edges fitted on the input (quantile method), a fitted categorical column to key an encoding on.
  **quantileTransform**: a value's position in the fitted distribution (rank normalisation, optionally as a
  normal score). **svd**: PCA / truncated-SVD scores of a numeric vector (several fields or an array).
  **smooth**: the curve of a target over a numeric key (penalised B-splines, strength by REML) and the
  target's residual from it. **copula**: the Gaussian or t copula of a few numeric inputs — an input's position
  given the others, how atypical the combination is, the dependence's log density. **transitionStats** / **spectralEmbedding**: over the values an entity takes one
  after another — the shrunk distribution of the next value given the previous one(s), and coordinates of a
  categorical state from its co-occurrences (PPMI + spectral factorisation).
- **Leakage checking** — every column carries a derived availability time and lineage (source, kind,
  evidence). Columns available after `predictAt` are rejected unless they are only consumed as
  intermediates; history windows over late-arriving fields are shifted automatically.
- **Grouped output** — `output.groupBy` re-aggregates rows into one record per context with a child array.

The compiled plan (expanded columns, availability status, stages, diagnostics) is logged at assembly
time; warnings and hints from the compiler are part of that report.

## Transform module common parameters

| parameter  | optional | type                              | description                                                    |
|------------|----------|-----------------------------------|----------------------------------------------------------------|
| name       | required | String                            | Step name. specified to be unique in config file.              |
| module     | required | String                            | Specified `feature`                                            |
| inputs     | required | Array<String\>                    | Input step names (flattened into one relation).                |
| waits      | optional | Array<String\>                    | Step names to wait for before processing.                      |
| strategy   | optional | [Strategy](../common/strategy.md) | Windowing strategy (batch, global window recommended). Row / context features follow it; a static fit (and its artifact) is always computed over the whole input in the global window. |
| parameters | required | Map<String,Object\>               | Specify the following individual parameters                    |

## Feature transform module parameters

| parameter  | optional | type                           | description |
|------------|----------|--------------------------------|-------------|
| sources    | required | String or Object               | Sources contract (see below): inline object, or a URI / local path / `data:` reference to a YAML or JSON document. File content is rendered with FreeMarker using the step `args`. |
| lineage    | required | Array<Object\>                 | Maps input fields to their source: `{fields: [...], from: <source name>, eventTime: <field>}`. Every field used by a feature must be declared here. |
| time       | required | Object                         | `field`: the event-time field of the input (must equal the sources' `eventTime`). The transform re-timestamps every element from this field, so it is the time axis of all history windows regardless of the source's `timestampAttribute`; rows whose value is null go to the failure output. `orderTieBreak`: fields declaring a total order for rows that share a timestamp. History is strictly past **by timestamp**: rows sharing a timestamp never see each other, and a row later the same day does see that day's earlier rows — so a feature over "earlier events of the same day" needs the event's actual time here (a date-granularity field makes every same-day row invisible to the others). |
| predictAt  | required | String                         | When the features are used: `event_time - PT10M`, `event_time` (the literal event time), ... Every emitted column must be available at or before this time. |
| entities   | optional | Array<Object\>                 | Subjects of sequence features: `{name, keys: [...], minInterval: <ISO8601>}`. `minInterval` is a declaration the plan relies on and the run audits (see [minInterval audit](#mininterval-audit-declaration-vs-data)). |
| contexts   | optional | Array<Object\>                 | Co-occurrence groups for context features: `{name, keys: [...]}`. |
| baselines  | optional | Array<Object\>                 | Named baselines: `{name, expr, context, emit}`. `expr` may wrap a numeric expression in a context op that reads one value per row of the group — `share` / `shareOfTotal`, `rank`, `zscore`, `gapToBest`, `percentile`, `median_diff`, `entropy`, `groupSize` — e.g. `share(1 / price)`, and the baseline then needs the `context` it is computed over. The ops that take parameters of their own (`softmax`, `ratingProb`, `poissonProb`, `residualize`, `harville`, `svd`, `shuffle`) are declared as ops of a context block instead (`baselines.expr.op`). Referenced by `type: residual` (`baseline:`), encoding / factorization `offset:` and the `softmax` op. Baselines are intermediate columns; `emit: <name>` also writes the value as an output column (the same number the softmax offset reads), which a `baseline` role can name. |
| features   | required | Array<Object\> or String       | Feature blocks (see scopes below). A string is a URI / path to a document whose `features` list is used. |
| fit        | optional | Object                         | Defaults for population features (overridable per block with `fit:`): `orderBy` (= time.field), `mode` (`expanding` \| `static` \| `fold` \| `forward`), `groupBy` (entity name: the fold unit), `folds` (number of folds for `fold`, default 5), `blocks` (`{bucket: year \| quarter \| month \| week \| day}` or `{size: <ISO-8601>}`, default `P90D`) `minBlocks` (default 1), `minHistory` (the same as a duration, rounded up to whole blocks; `minBlocks` wins) and `window` (the range of blocks a row reads) for `forward`, `artifact` (`{uri, refit, id}` or the URI string — see *Static fits and artifacts*, *Out-of-fold fits* and *Forward block fits*). |
| engine     | optional | Object                         | Runtime knobs that do not change the plan. `parallelWaves` (default `true`): evaluate the independent stages of each wave in parallel and merge them by row id (see *Performance and sizing*); `false` runs the stages as one linear chain. `rowId`: input fields identifying a row (a natural key) for that merge; without it every row gets a random id pinned by one extra Reshuffle before the first fan-out. `spill`: the per-key sort of the keyed stages — `memoryMB` (in-memory buffer per key before sorted chunks are spilled to worker-local disk; default derived from the worker heap: a quarter of the heap shared by the cores, clamped to 16-256 MB; the `--featureSpillMemoryMB` pipeline option sets it for every feature step), `directory` (spill directory on the worker, default `java.io.tmpdir`), `compress` (deflate the chunk files, default false). See *Performance and sizing*. |
| output     | optional | Object                         | `prefix` (output name prefix), `nullPolicy` (`keep` \| `fillZero` — missing numeric feature values become 0 \| `indicator` — adds `<name>_isnull` flags for sequence / population / validFor columns), `exclude` (a list of `<block>.*` (the whole block), exact canonical column names, block names, or lineage selectors `derivedFrom:market`, `evidence:declared`, `scope:population`, `block:<name>` — not globs or regular expressions; a pattern matching nothing is a warning `output.exclude.unmatched`), `groupBy` (context name), `parentFields` (input fields placed on the parent record), `childName` (field name of the child array, default `rows` — rename it when it collides with a reserved word downstream), `passThrough` (`all` (default) \| `keys` \| `none`: which input fields are copied to the output; input fields are not availability-checked, so `keys` — time.field, entity / context keys, tie-break and parentFields — makes the table safe to consume with `SELECT *`), `roles` (the data contract: `group` / `time` / `entity` / `label` / `baseline` / `weight` → an input field, a context / entity name or a baseline name; role fields always pass through and are recorded in the manifest so consumers never treat them as features), `include` (the output projection: a list of column names, or a URI / path to a JSON array / `{columns: [...]}` / one-name-per-line file such as a screening step's pass list, or `{from: [uri, ...], mode: union \| intersection}` combining several such files — `union` (default) keeps every name in first-appearance order, `intersection` the first file's names present in all; when declared it replaces `exclude`), `manifest` (URI of the assembly-time manifest, see [Output contract](#output-contract-roles-include-manifest)). |
| audit      | optional | Object                         | `observedAt` (`count` (default) \| `fail` \| `off`): what the [observedAt audit](#observedat-audit-declaration-vs-data) does with a row whose observation time is after the declared availability — count it (metrics + run manifest), route it to the failure output, or skip the audit. |

### Sources contract

```yaml
sources:
  - name: listings
    eventTime: session_time        # event-time field of the rows
    availability: atEventTime      # table default: known once the event exists (pre-event information)
    mutability: appendOnly         # appendOnly | corrections
    ingestionLag: PT0S             # delay between a value becoming known and reaching the input
    settlementLag: PT30M           # concretizes after(event): event_time + settlementLag
    snapshotOf: {source: listings_snapshot, at: "event_time - PT6H"}   # corrections: training values come from a point-in-time snapshot
    keys: [session_id, seller_id]
    fields:
      - {name: start_price, type: float64, kind: attribute}
      - {name: current_bid, type: float64, availableAt: "event_time - PT10M", observedAtField: snapshot_time, kind: market, validFor: PT15M}
      - {name: sold, type: int32, availableAt: after(event), kind: outcome}
```

| field attribute   | description |
|-------------------|-------------|
| `type`            | A scalar type name (`float64`, `int64`, `string`, `timestamp`, `date`, ...) or `array<element type>` (e.g. `array<float64>` — the vector input of `type: svd`; nested arrays are not accepted). No feature op produces an array, so an array field always comes from the input. |
| `availableAt`     | `atEventTime` (pre-event), `event_time ± <duration>`, `after(event)` (= event_time + settlementLag), `atRowCreation`. Defaults to the table `availability`. |
| `ingestionLag`    | Upper bound of the delay until the value is present in the input relation. The checks use `availableAt + ingestionLag`. |
| `observedAtField` | Field holding the time the value was actually observed. **Required** for pre-event claims (`event_time - δ`, `atRowCreation`) unless `evidence: declared` is stated explicitly. |
| `evidence`        | `measured` (default with observedAtField) or `declared` (not auditable). `kind: market` with `declared` is an error unless `allowDeclared: true` with a `justification`. |
| `kind`            | Free lineage tag (`market`, `outcome`, `attribute`, ...), propagated to every derived column as `derivedFrom`. |
| `validFor`        | How long the value stays meaningful (freshness). |

**Calendar clocks (`clocks:`).** Next to `sources`, the document may declare calendars — business days, trading
sessions — on which windows, decay and fit blocks are counted instead of wall time:

```yaml
sources: [...]
clocks:
  - {name: business, type: calendar, dates: [2025-01-06, 2025-01-07, ...]}   # UTC dates, any order
  - {name: trading, type: calendar, uri: "gs://bucket/calendars/trading_days.csv"}   # one date per line / first CSV column, or a JSON array
```

- A row's **position** on a calendar is the ordinal of the last tick on or before its (UTC) date: a Sunday sits on
  the Friday before it. A date before the first tick sits before tick 0 and a date after the last tick on the last
  one, so a calendar must cover the data's range (plus the longest window).
- `window: {maxAge: 20, clock: business}` keeps the past rows whose position is at least the row's minus 20 (the
  row's own tick included, as `maxAge` on wall time includes `t − maxAge`); the window token is `20business`. Also on a
  keySet window. `maxEvents` / `filter` combine as usual; a `direction: future` window stays on wall time
  (`clock.direction`).
- `decayBy: business` (`ewma`, `summarize.dynamics`) measures ages in ticks: a halflife of 5 is five business days,
  whatever falls in between.
- `fit.blocks: {size: 20, clock: business}` makes blocks of 20 ticks (`fit.mode: forward`, time folds); a keySet
  window on the same clock is then counted in those ticks (`clock.fit` when the blocks are on another clock), and
  `fit.window` / `minHistory` / `purge` durations round with the calendar's mean tick spacing.
- **Availability stays on wall time**: `availableAt`, `ingestionLag` and the window shift they cause are durations —
  a clock measures windows, not knowledge.
- A `uri` is read at assembly (like `output.include`); the **dates** are part of the plan hash, so a new holiday is a
  new plan while a comment, a header or a reformatting of the file that leaves the ticks alone is not.
- A clock's `name` rides into generated column names (the window token `20business`), so it is an identifier
  (letters / digits / `_`, not starting with a digit) other than `time` and `events`; a duplicate name is rejected
  (`sources.clocks.name`) rather than silently overriding the earlier declaration. `clock.unknown` names an
  undeclared clock and lists each declared one with its tick count and coverage; `window.clock`, `fit.blocks.clock`
  and `sources.clocks.*` report malformed declarations.

### Feature scopes

```yaml
features:
  - {name: price_per_unit, scope: row, expr: "start_price / quantity"}
  - {name: time_parts, scope: row, type: datetime, input: session_time, derive: [month, dayOfWeek], cyclical: true}
  - {name: price_bin, scope: row, type: bin, input: start_price, edges: [10, 50, 100]}
  - {name: cat_grade, scope: row, type: cross, inputs: [category, condition_grade]}
  - {name: grade_is, scope: row, type: indicator, input: condition_grade, values: [good, fair]}   # grade_is_good, grade_is_fair (0/1)
  - {name: kept_grade, scope: row, type: equals, inputs: [condition_grade, recent_all_condition_grade_lag1]}  # 1/0, null if either side is null
  - {name: vs_market, scope: row, type: residual, input: share, baseline: market, on: identity}
  - {name: placebo_noise, scope: row, type: noise, distribution: normal, seed: 20260717}   # information-free column (see Placebos)
  - {name: bids, scope: row, type: vector, input: bid_path, funcs: [mean, slope, argmax]}   # readouts of an array<float64> field (see Array readouts)
  - {name: persist, scope: row, type: dependence, input: steps__category__step__distribution, funcs: [kendall, lowerTail]}   # a cell distribution's rank dependence (see Rank dependence of a cell distribution)

  - name: relative                  # context: inputs × ops, or ops with their own fields
    scope: context
    context: session
    inputs: [start_price, current_bid]
    ops: [rank, zscore, shareOfTotal]
    excludeSelf: false
  - name: composition
    scope: context
    context: session
    ops:
      - {type: countByValue, fields: [condition_grade]}                      # map<value, count> column
      - {type: countByValue, fields: [condition_grade], values: [good, fair]}  # one INT64 column per value (sink / model friendly)
      - {type: entropy, fields: [condition_grade]}
      - {type: groupSize}
  - name: open_bids                 # the group's rows that meet a condition (see Rows of a context group)
    scope: context
    context: session
    filter: "quantity >= 1"
    ops:
      - {type: shareOfTotal, expr: "1 / current_bid", filter: "current_bid > 0", as: inv_bid}
      - {type: groupSize}
  - name: prob                      # group softmax: a model score into a probability, on top of a baseline
    scope: context
    context: session
    ops:
      - {type: softmax, field: model_score, offset: market, temperature: 1.3, as: pWin}
  - name: placebo                   # the field's values permuted within the group (see Placebos)
    scope: context
    context: session
    ops:
      - {type: shuffle, fields: [start_price], seed: 20260717}

  - name: recent                    # sequence: strictly-past rows of the entity
    scope: sequence
    entity: seller
    windows:
      - {maxEvents: 5}
      - {maxAge: P365D, filter: "category = $self.category"}   # as: <name> names the window segment (a filter has no token of its own)
    ops:
      - {type: lag, fields: [sold, start_price], k: 2}
      - {type: delta, field: start_price, k: 1}
      - {type: trend, field: start_price, k: 5}
      - {type: regression, field: final_price, against: start_price, funcs: [beta, corr]}   # two series (see Two-series and fractional-difference ops)
      - {type: covariance, fields: [start_price, final_price, quantity], funcs: [absorption, meanCorrelation]}   # k series together (see Joint variation of several series)
      - {type: fracdiff, field: start_price, d: 0.4, k: 20}
      - {type: ewma, expr: "sold >= 1", halflife: [3, 10], decayBy: events}
      - {type: runLength, field: condition_grade, value: good}   # a declared value matches a numeric field as a number (value: 1 = 1.0)
      - {type: sinceEvent, predicate: "sold = 1", unit: [events, days]}
      - {type: countMatch, predicate: "sold = 1"}
      - {type: countMatch, predicate: "sold = 0", as: losses}   # as: names the column (two predicates of one op type need it)
      - {type: ewma, expr: "start_price / quantity", halflife: [3], as: unit_price}  # as: replaces the anonymous __e{n} segment
      - {type: aggregate, field: start_price, funcs: [count, mean, max]}
      - {type: aggregate, funcs: [count]}        # COUNT(1): every visible past row, nulls included
      # with a field, a null / NaN / ±Infinity value is missing: it counts for no statistic, count included
      - {type: aggregate, field: sold, funcs: [count, mean], weightBy: "exp(-abs(start_price - $self.start_price) / 50)", as: near}  # similarity-weighted (see Weighted aggregates)

  - name: enc                       # population: expanding encoding, keySets × windows × targets × stats
    scope: population
    type: encoding
    keySets:
      - keys: [seller_id]
      - keys: [category]
        windows: [{maxAge: P365D}]
    targets:
      - {stats: [count]}
      - {field: sold, stats: [mean]}
      - {expr: "final_price / start_price", stats: [mean, std]}
      - {field: final_price, stats: [quantile, q25, quantile90]}   # median, 25th and 90th percentile of the past values
    naming: "{block}__{keys}__{window}__{target}__{stat}"
    maxFeatures: 100
```

Encoding stats: `count` (rows), `share` (leaf count / global count), `mean` / `rate` (shrinkable), `std`,
`distribution` (map of value shares), and `quantile` — the median — or `quantile<NN>` / `q<NN>` for the NN-th
percentile (0..100), linearly interpolated between the past values (R type 7 / numpy default). `std`
and the quantiles are read from the key's own past values (no shrinkage: a quantile of an interpolated
distribution is not the interpolated quantile); `distribution` shrinks along the lattice when the block
declares `shrinkage` (Dirichlet-Multinomial per-category pseudo-counts, see *Shrinkage*). All three need
the key's value distribution, so they are available in the expanding fit only — `fit.mode: static` /
`fold` / `forward` keep (n, Σy, Σy²) per key and reject them. A NaN target (or baseline) value counts as
missing for every numeric encoding stat, like null. `distribution` is a map column by default; with
`values: [...]` on the target (`- {field: condition_grade, stats: [distribution], values: [good, fair]}`)
it is emitted as one FLOAT64 column per listed category instead (`<column>_<value>`: the category's share,
0 when it has no mass, null when the key has no history) — the same rule as `countByValue`, for a sink
such as BigQuery or a model that takes flat numeric columns. Categories are matched by their string form
(an INT64 category `1` is `values: [1]`); unlisted categories are not emitted, and `values` on a target
without `distribution` is an error (`encoding.target.values`).

**Baseline offset (`offset: <baseline>`).** A block may subtract a named baseline from its target
(`offset: market` with `baselines: [{name: market, ...}]`; the block then computes at `predictAt`,
`encoding.offset.computeAt`). The baseline is read from the **past rows** next to their outcome, never from
the current row (the value is the residual term alone), so its availability counts on the past side like the
target's: a baseline over pre-event market fields costs nothing, while a baseline over an outcome field (a
settled price) shifts the window near edge by that outcome's lag — `windowShift`, exactly as a target of
that kind does — and delays the blocks a `fit.mode: forward` fit may read (a `fit.mode: static` / `fold`
fit is unchanged: its statistics are an artifact of the fit boundary). A target-less level (the row counts
behind `count` / `share`) reads no baseline and takes no shift from it. Such a baseline is a valid offset
even though the current row cannot see its own value yet — so `baselines[].emit` of it stays an
`availability.violation`, unless the emitted copy is the evaluation baseline (`output.roles.baseline`),
which is post-event by declaration like a label: status `label`, never a feature, read by the evaluation
after the fact. A baseline's `context` is one event: its rows share the event time, so the value a past
row contributes is known at that row's own lag — a context whose rows spread over hours would read
outcomes settled later than the row's lag says. The offset is an additive term on the
shrinkage scale:

- `scale: identity` (default) — every statistic is taken over `target − baseline`: `mean` / `rate` are the
  key's mean residual (shrunk toward the parent's), `std` the residual spread. A past row whose baseline is
  missing (or NaN) has no residual: it is left out of every statistic of the target, the target's `count`
  included, in the expanding replay and in the static / fold / forward fits alike (the target-less row count
  and `share` count every row).
- `scale: logit` / `log` — each level's own term is the **score-type** estimate of the key's log-odds
  (log-rate) ratio against its baseline: `S / V` with `S = Σ(y − b)` over the level's rows and `V` their
  information at the baseline, `Σ b(1 − b)` on logit and `Σb` on log — one scoring step from the baseline,
  exact to first order, and finite for every key: a key with no success in n rows reads `−Σb / V`, which
  grows with n toward `−1 / (1 − b̄)` instead of diverging (the transformed mean `logit(ȳ) − logit(b̄)` is
  undefined there and a clamp would leak its constant into the value). The leaf shrinks that term toward
  the parent's term **by information**, `V / (V + λ′)`, so a key of rare events is trusted less than a key
  of the same row count at even odds. Under `weights: fixed`, `λ′` is `priorWeight` rows of the average
  information of the lattice's coarsest (root) level (a declared `priorWeight` keeps its meaning of "rows of
  average information"): `λ′ = priorWeight · V_root / n_root`, both read from the row's root-level totals as
  they stand, never reduced by leave-node-out (`estimator: joint` reads the information per row of the cells
  it solves instead). The level's own term is `S_k / V_k` with no ridge, weighted by `V_k / (V_k + λ′)`;
  under leave-node-out (the default; `leaveNodeOut: false` turns it off) every level above the leaf takes
  `S_k` and `V_k` minus the leaf's, in the term and in the weight alike — the leaf's own are never reduced.
  Under `weights: varianceComponents`, `λ′` is `1 / τ²` with the between-key variance τ² estimated on the
  score scale. The **composed value is the term itself** — a residual on the scale, *not* a probability or rate — with
  `deviations` on the same scale and `effectiveN` in rows (info `encoding.offset.additive`). The levels
  keep a hidden `Σ baseline` (`<level>__sumoff`) and, on logit, `Σ b(1 − b)` (`<level>__suminfo`) next to
  `Σ(y − b)`, in the expanding replay and in the static / fold / forward artifacts alike; `std` and the
  quantiles stay statistics of the identity residual. A level whose rows carry no information (every
  baseline at 0 or 1 — e.g. a baseline that is 0 for every row of a cold-start key) has no term of its own
  and falls back to its parent, as an unseen level does. `estimator: joint` fits the same per-cell terms
  weighted by their information (a cell without information is skipped). A keySet with its own
  identity-scale or disabled `shrinkage` stays on the residual statistics above. The plan hash of a spec with an
  offset on logit / log names this estimator, so an artifact fitted by the earlier transformed-mean estimator is
  not addressed by it (the block is fitted again); an artifact pinned by `fit.artifact.id` that predates the
  `suminfo` statistic is refused with a refit advice.

### Two-series and fractional-difference ops (sequence `regression`, `fracdiff`)

```yaml
- name: vs_index
  scope: sequence
  entity: seller
  windows: [{maxAge: P90D}]
  ops:
    - {type: regression, field: final_price, against: start_price, funcs: [beta, corr]}   # vs_index_90d_final_price_vs_start_price_beta / _corr
    - {type: regression, field: final_price, against: start_price, lag: 1, funcs: [corr]} # ..._vs_start_price_lag1_corr
    - {type: regression, field: final_price, against: start_price, funcs: [spearman, kendall, quadrantAsymmetry]}  # rank dependence
    - {type: regression, field: final_price, against: start_price, funcs: [residualZ, halfLife, adf]}               # the spread's mean reversion
    - {type: fracdiff, field: start_price, d: 0.4, k: 20}                                 # vs_index_90d_start_price_fracdiff0p4
```

- **`regression`** reads two fields of the entity's past events — `field` (y) regressed against `against` (x):
  `cov` (population covariance), `corr`, `beta` (= cov / var x, the slope of y on x), `intercept`, `r2`
  (default `[beta, corr]`). An event contributes when both values are present (not null / NaN / ±Infinity); every func needs two
  contributing events; `corr` / `r2` are null when either series is constant, `beta` / `intercept` when x is.
  The other series is an ordinary field of the row (a market or group series joined onto each row upstream).
  The key is `against`, not `on` — YAML 1.1 reads a bare `on` as a boolean.
- **Rank dependence** — the same pairs read as ranks within the window, so a monotone transform of either series
  (a log, a price in another currency) changes nothing and an outlier is just the largest rank:
  - `spearman` — the correlation of the mid-ranks (ties share the mean of their ranks);
  - `kendall` — τ_b, the tie-corrected Kendall correlation: (concordant − discordant pairs) over the pairs not tied;
  - `quadrantAsymmetry` — with `u` the pairs' ranks over n + 1 (`q`, default `0.75`, in (0.5, 1)):
    `(#{u_x < 1 − q and u_y < 1 − q} − #{u_x > q and u_y > q}) / n` — positive when the two series fall together
    more often than they rise together, negative for the reverse. Its expectation is 0 for any elliptical
    dependence (normal, t), so it measures an asymmetry no correlation can, without assuming a family. It is null
    while a corner holds fewer than 5 pairs in expectation (`(1 − q) · n < 5` over the window's n pairs: 20 at
    the default `q`, so a `maxEvents` window shorter than that — plus the `lag` — never yields a value);
    a declared `q` other than the default is in the column name (`_quadrantAsymmetry0p9`).

  All three are null with fewer than two pairs or a constant series, and combine with `lag`. Tail dependence
  *within* a window is deliberately not offered: with tens of events a 0.9 tail holds a handful of points, which
  is noise (for that, the population `copula` with `diagnose`, or per key the rows pooled into a cell
  distribution: row `type: dependence`, see *Rank dependence of a cell distribution*). A family's tail dependence is a function of
  Kendall's τ, so it is a row `expr` over the `kendall` column rather than another func — Clayton's lower tail
  `kendall > 0 ? pow(2, -(1 - kendall) / (2 * kendall)) : 0`, Gumbel's upper tail `kendall > 0 ? 2 - pow(2, 1 - kendall) : 0`
  — and carries nothing more than τ for a tree model.
- **The spread's mean reversion** — the residuals `e_i = y_i − a − b x_i` of the window's least-squares line are
  the *spread* between the two series (a pair's log prices, the same quantity in two markets), and these funcs say
  where it stands and how fast it returns (Engle–Granger's second stage over a window):
  - `residual` — the spread at the window's latest event, in the units of `field` (the current row's own spread is
    a row `expr` over the `intercept` / `beta` columns: `y − intercept − beta · x`);
  - `residualZ` — that spread over the residual standard error `√(Σ e² / (n − 2))`: how far from its usual size;
  - `ar1` — the lag-1 regression of the spread on itself, `φ = Σ e_i e_(i−1) / Σ e_(i−1)²` (no intercept, the
    residuals have mean 0): 1 is a random walk (no cointegration), 0 a spread that forgets itself every event;
  - `halfLife` — `−ln 2 / ln φ`, the events the spread takes to halve, for `0 < φ < 1` (null when it does not revert,
    `φ ≥ 1`, or overshoots, `φ ≤ 0`);
  - `adf` — the Dickey–Fuller statistic of the spread, `(φ − 1) / se(φ)` from `Δe_i = (φ − 1) e_(i−1) + u_i` (no lags,
    no constant). More negative = stronger reversion; its critical values are Engle–Granger's, not the normal's, so
    it ranks pairs by the strength of their reversion rather than tests them.

  The residuals are consecutive among the window's complete pairs (a pair with a missing value is left out). All
  five are null below three pairs (`adf` four) and for a constant `x` (no line — where `beta` is null too); for a
  spread of nothing (`y` on the line, up to rounding) `residual` reads 0 and the other four are null. `residual` /
  `residualZ` read the latest **past** event (strictly past, like every sequence op). They combine with `lag`, but
  not with a `direction: future` window (they read the spread in time order). A half-life in events is in time only
  where the entity's events are evenly spaced.
- **`lag: k`** (lead-lag) pairs `field` of each event with `against` **k events earlier** inside the window —
  "does x lead y by k events" (swap the two fields for the other direction; `lag` ≥ 0). Columns are named
  `..._lag<k>_<func>`.
- **`fracdiff`** is the fractional difference `(1 − B)^d` of the field, truncated to its first `k`
  coefficients (`w0 = 1`, `wj = −w(j−1) · (d − j + 1) / j`; default `k: 20`) and applied to the last `k` past
  events: `0 < d < 1` makes a level series stationary while keeping memory, `d: 1` is the plain first
  difference. It needs `k` past events without a missing value among them (null otherwise — a fixed-width
  filter over fewer terms would be a different series). Like every sequence op it is strictly past: the value
  as of the latest past event, not including the current row.
- **Cost / retention.** A same-event `regression` runs incrementally (running cross moments, evicted under
  `maxAge`) — O(1) per row like a plain aggregate. A lagged `regression`, the rank funcs and the spread funcs are
  evaluated by scanning the window per row (an event entering the window moves every other event's rank, and the
  line the spread is read from, so nothing is kept running; `kendall` is O(w log w), `spearman` /
  `quadrantAsymmetry` sort the window, the spread funcs are two passes over it): bound it with `maxAge` or
  `maxEvents` (otherwise `sequence.window.unbounded`). `fracdiff` keeps
  only its last `k` events.
- Diagnostics: `sequence.regression.against` (missing / non-numeric), `sequence.regression.func` (unknown: error; a
  `maxEvents` window whose `maxEvents − lag` pairs cannot reach three — four for `adf` — makes the spread funcs
  always null: warning), `sequence.regression.lag`, `sequence.regression.q` (outside (0.5, 1): error; declared without
  `quadrantAsymmetry` among the funcs: warning; a `maxEvents` window whose `maxEvents − lag` pairs can never fill a
  corner: warning), `sequence.fracdiff.d` (required, in (0, 2]), `sequence.fracdiff.k` (≥ 2).

### Joint variation of several series (sequence `covariance`)

```yaml
- name: joint
  scope: sequence
  entity: seller
  windows: [{maxAge: P90D}]
  ops:
    - {type: covariance, fields: [start_price, final_price, quantity], funcs: [absorption, effectiveRank, meanCorrelation, logDet, count], as: j}   # joint_90d_j_absorption / _effectiveRank / _meanCorrelation / _logDet / _count
    - {type: covariance, fields: [start_price, final_price, quantity], funcs: [absorption], components: 2, standardize: true}   # joint_90d_start_price_final_price_quantity_absorption2_z
```

- **`covariance`** reads k numeric fields (2 to 64) of the entity's past events *together* and emits readouts of
  their covariance / correlation matrix over the window — one column per func, not one per field. A past event
  contributes when every field is present (not null / NaN / ±Infinity), so every readout is over the same events.
  The columns are named by `as`, else by the fields joined: `<name>_<window>_<as | f1_f2_…>_<func>`; the parameters
  that change a value are in its name (`absorption<c>` for a declared `components`, `_z` after `absorption` /
  `effectiveRank` under `standardize`), so two ops over the same series can sit in one block. With more than four
  fields declare `as` (hint `sequence.covariance.as`): the joined names can exceed a sink's column-name limit.
- **Funcs** (default `[absorption, meanCorrelation]`; every one but `count` is null with fewer than two contributing events):
  - `absorption` — the share of the total variance carried by the leading `components` eigenvalues of the covariance
    matrix (default 1): near 1 when one source moves every series, near 1 / k when they move independently with
    equal variance. `components` must be below k (all k would read 1); a value other than 1 is in the column name
    (`_absorption2`).
  - `effectiveRank` — the participation ratio `(Σλ)² / Σλ²` of the eigenvalues: the number of equal, independent
    sources that would spread the variance as the series do (k for uncorrelated series of equal variance, 1 when
    one source drives them all).
  - `meanCorrelation` — the mean of the pairwise correlations.
  - `logDet` — the log determinant of the correlation matrix: 0 when the series are uncorrelated, towards −∞ as
    they become collinear. Null while the window holds no more events than series (n ≤ k: the matrix is singular)
    or a series is collinear with the others.
  - `count` — the contributing events (int64; 0, never null).
- **`standardize: true`** makes `absorption` / `effectiveRank` read the eigenvalues of the correlation matrix instead
  of the covariance matrix (`_absorption_z` / `_effectiveRank_z`): series of unlike scale (a price and a count) would otherwise let the largest variance
  decide the ratio. `meanCorrelation` and `logDet` are of the correlation matrix either way, and every correlation
  readout is null when a series is constant over the window.
- **Cost / retention.** The op runs incrementally: one running k × k cross-moment state per op and window, shared
  by its funcs (taken about an anchor that follows the window, so a common level or a trend stays out of the
  products; evicted under `maxAge`),
  O(k²) per event and one k × k eigendecomposition per row read, shared by the funcs that read it — the window's
  length does not enter. Under
  `maxEvents` or a general `filter` it re-reads the window per row: bound it with `maxAge` / `maxEvents` (a filter
  alone keeps the whole filtered history, `sequence.window.unbounded`). Not defined over a `direction: future` window.
- Diagnostics: `sequence.covariance.fields` (fewer than 2 or more than 64 fields, a field listed twice),
  `sequence.op.type` (a non-numeric field), `sequence.covariance.func`, `sequence.covariance.components` (error
  outside [1, k − 1]; warning when declared without `absorption` among the funcs), `sequence.covariance.standardize`
  (warning: declared without `absorption` / `effectiveRank` among the funcs), `components.invalid` /
  `standardize.invalid` (not an integer / not `true` or `false`), `sequence.covariance.as` (hint: more than four
  fields without `as`), `sequence.weightBy.op` (`weightBy` is an `aggregate` parameter).

### Ratings from contests (sequence `rating`)

```yaml
contexts:
  - {name: session, keys: [session_id]}
features:
  - name: skill
    scope: sequence
    entity: seller                     # the rated player
    ops:
      - {type: rating, field: final_price, context: session, order: descending}             # skill_all_final_price_rating_mu / _sigma
      - {type: rating, field: final_price, context: session, order: descending, method: elo, as: elo, funcs: [mu, count, delta]}  # skill_all_elo_mu ...
      - {type: rating, field: final_price, context: session, order: descending, tau: 2, tauPer: P30D, as: rested}                 # the uncertainty reopens with the time away
      - {type: rating, field: final_price, context: session, order: descending, method: bradleyTerry, pairs: mean, as: bt}       # large fields: a contest weighs like one game
      - {type: rating, field: quantity, context: session, method: poisson, rho: -0.1, as: scored}                                # two-row contests scored as counts: skill_all_scored_attack / _defence / _mu / _sigma
  - name: field                        # the rating against the others of the same session: an ordinary context block
    scope: context
    context: session
    inputs: [skill_all_final_price_rating_mu]
    ops: [zscore, gapToBest]
```

A **rating** is the entity's strength as its past *contests* tell it: every contest moves all its players at
once, by how the result compares with what their ratings expected — so beating strong opponents counts for
more than beating weak ones, which no per-entity aggregate of the outcome can express.

#### Contests, methods and readouts (`context`, `method`, `tauPer`, `funcs`)

- **`context`** names the contest (a `contexts[].name`): the rows of one group **sharing an event time** are
  one contest; **`field`** is its numeric outcome and **`order`** says which end is better — `ascending`
  (default: a rank or finishing position, smaller is better) or `descending` (a score, larger is better).
  Equal outcomes are ties. A row without a contest key, an entity key or a finite outcome takes no part, and a
  contest needs two distinct players. A player with several rows in one contest takes part once per row and
  receives the sum of their changes (its own rows are not compared with each other in `elo` / `bradleyTerry` / `gaussian`).
- **`method`**: `plackettLuce` (default) and `bradleyTerry` are the closed-form Bayesian updates of Weng & Lin
  (2011) over a Gaussian strength `(mu, sigma)` — the ranking likelihood, and all pairs of the contest;
  `elo` is the pairwise logistic update with `kFactor` shared over the opponents (no uncertainty);
  `gaussian` is the **margin-of-victory** update: the outcome is read as a continuous score `y_i = s_i + e_i`
  (the strength plus a performance noise of sd `beta`), and every strength of the contest is conditioned at
  once on the outcomes up to a common shift — exact Gaussian conditioning, in closed form: with
  `w_i = 1 / (sigma_i² + beta²)` and the residuals `r_i = y_i − mu_i`, `mu_i += sigma_i² · w_i · (r_i − r̄)` where
  `r̄` is the `w`-weighted mean residual of the contest, and `sigma_i² *= 1 − sigma_i² · w_i · (1 − w_i / Σw)`.
  For two entries that is the pairwise update on their margin (`c² = sigma_i² + sigma_q² + 2 beta²`); for a
  field it is one observation per entry, not `k − 1` independent pairs — the TrueSkill "score" extension, the
  counterpart of a margin-of-victory Elo. A close finish moves the ratings little and a rout a lot, which the
  ordinal methods cannot tell apart; the moves of a contest sum to zero; a tie between equals moves nobody and
  still narrows everyone. No `pairs` applies. The prior `mu` / `sigma` and `beta` are in the
  **outcome's units** (a margin in seconds, a standardised time: `mu: 0, sigma: 1, beta: 0.5`), so `sigma` and
  `beta` must be declared (`sequence.rating.gaussian.units`) and `mu` defaults to 0.
  `poisson` is the **scoring** update for contests of two rows — matches — whose outcome is the count each side
  scored (goals, points, runs): a row's score is Poisson with the rate `exp(attack_i − defence_j + offset_i)`, its
  attack less the opponent's defence (a defence is as good as it keeps the opponent's rate down), the `offset` a
  known shift of the log rate (a home advantage: `ln` of the rate ratio). Every player holds **two** ratings,
  `attack` and `defence`, both from the prior `(mu, sigma)`, and a match conditions the four of them at once — one
  Laplace step from the prior means, the Poisson counterpart of Weng & Lin's: with the gradient `g_i = y_i − λ_i`
  and the information `λ_i` along `(attack_i, −defence_j)`, the move is `(V⁻¹ + I)⁻¹ g`, two 2 × 2 solves. A score
  above the expected rate raises the attack and lowers the opponent's defence alike, so the sum `attack + defence`
  is what a match identifies against an average opponent: `mu` / `delta` / `deviation` / `z` read it and `sigma` its
  uncertainty. The dependence of the two scores: `rho` (Dixon & Coles 1997; in (−1, 1), about −0.1 for football)
  reweights the four low-score results — 0–0 and 1–1 more likely than independence says, 1–0 and 0–1 less — and
  enters the gradient; `covariance` (the bivariate Poisson of Karlis & Ntzoufras: the two scores share a common
  Poisson component of that mean, their covariance, so a row's expected score is `λ_i + covariance`) takes the
  common part's conditional mean off both scores. One of them; both default to 0 (independent scores); integer
  scores only (a non-integer outcome reads as plain Poisson). `order` is `descending` (`ascending` is rejected),
  `beta` does not apply (the noise is the Poisson's own), `mu` defaults to 0 and `sigma` to 0.5 (a log rate: two
  sds let a rate vary by e^±1), no `pairs`, no team (`with` / `team`); `tau` / `tauPer` / `tauBy` drift both
  ratings. A contest of other than two rows, of two rows of one player, or with a negative score is skipped
  (`count` tells). The expected score of a row against its opponent is `exp(attack_i − defence_j + offset_i)`: the
  context op `poissonProb` reads it over the match from the `attack` / `defence` columns — expected scores, win /
  draw / lose, the total over a line (see *Match probabilities* below). The rate has **no intercept**: `mu`
  moves attack and defence alike, so at the prior every row expects `exp(offset)` — 1 without an offset, whatever
  `mu` is. Where a typical score is far from 1 (points rather than goals), put its `ln` into the `offset` (a
  baseline `ln(mean score)`, plus any home advantage): otherwise a first match moves a rating by several log units
  in one step (a 100-point score from the prior: about +16). A `poisson` op without an `offset` is hinted
  (`sequence.rating.poisson.intercept`).
  Parameters: `mu` (prior, default 25; elo 1500; gaussian / poisson 0), `sigma` (default `mu / 3`; poisson 0.5),
  `beta` (performance noise, default `sigma / 2`; not poisson), `tau` (added to every participant's variance before
  a contest — strengths drift — default `sigma / 100`), `tauPer` (a duration: `tau` becomes the drift per that much
  time away, see *Drift in time*), `pairs` (`bradleyTerry` only: `all` (default) | `adjacent` | `mean`, see *Field
  size*), `top` / `depthScale` (`plackettLuce` only, see *Depth of a ranking*), `rho` / `covariance` (`poisson`
  only: the dependence of a match's two scores), `offset` / `tauBy` (see *Per-row inputs*); elo: `kFactor` (32),
  `scale` (400).
- **Drift in time (`tauPer`).** By default `tau²` is added once per contest the player takes part in, so ten
  months away and a contest a week ago leave the same uncertainty — where contests are irregular, the absence
  is the very thing that makes a strength uncertain. With `tauPer: P30D` the variance grows by `tau² · Δt /
  tauPer` over the time `Δt` since the player's **previous contest** (as the ratings know it: a contest whose
  outcome is not yet available has not happened), and nothing on a first contest — the prior is the whole
  uncertainty already. The `sigma` a row reads carries the drift **up to the row**, so a returning player reads
  wide before the contest that will narrow it again; `mu` does not move. `tau` must then be declared (the
  default is sized for one contest): choose it from how far a strength wanders — with the default prior
  (`sigma` 8.33), `tau: 2, tauPer: P30D` takes a settled player (`sigma` 3) to 7 after ten months away.
  Size `tauPer` well above the outcome's availability lag (`settlementLag` + `ingestionLag` + the `predictAt`
  offset — the window shift of the column): the newest contest the ratings may know is always that far back, so
  that lag is a floor under `Δt` that every row carries, and a `tauPer` near it inflates every `sigma` by a
  constant instead of telling absences apart. `bradleyTerry` / `plackettLuce` / `gaussian` / `poisson` only; the period is wall time.
- **`funcs`** (default `[mu, sigma]`; elo `[mu]`; poisson `[attack, defence, mu, sigma]`): `mu`, `sigma`, `count` (contests rated so far), `delta`
  (the rating's change in its last contest, null before the first), `deviation` (`mu` net of the prior: what the
  contests added, 0 before the first) and `z` (`mu` standardised against the mean and sd of `mu` over the
  **pool's rated players** — the entity's players rated so far, one pool per `$self` filter value and, in a team,
  per member entity; null until two players with different ratings are known). `z` reads a level free of the
  pool's own scale and shift, which is what makes a member of a team comparable in itself (below). An entity never
  rated reads the prior (`count` 0, `deviation` 0, `z` at the prior's place), a row without the entity key reads null.
  Under `poisson`, `attack` and `defence` are the player's two ratings; `mu` / `delta` / `deviation` / `z` read their
  sum and `sigma` the sum's uncertainty (never rated: both at the prior, the sum at twice it).
  Columns are `{block}_{window}_{field}_rating_{func}`,
  or `{block}_{window}_{as}_{func}` with `as` — needed when one field is rated by two methods.

#### Snapshots, the strict past and the replay (`fit.artifact`)

- **Serving from a snapshot (`fit.artifact` on the block).** A rating is a replay of every contest of its pool,
  so serving it from scratch means replaying the whole history for a handful of rows. With
  `fit: {artifact: {uri: gs://bucket/feature}}` on the block — the block's own setting: the top-level `fit.artifact`
  is not inherited, a snapshot is an explicit choice — the replay writes the state of every pool after it is
  done, `<uri>/<planHash>/<block>.rating/<state>.<pool>.json`, one file per rating op and pool. What a later run
  does with a pool's snapshot depends on where its input starts: an input that starts **after** the snapshot's
  last folded contest **continues from it** and folds only the contests after that time — the serving form: the
  input holds the rows to serve plus every contest since, and reads the same ratings the full replay would give;
  an input that **reaches back** to or before that time (a full-history backfill, an overlapping range, a retried
  attempt of the pool that wrote the file) **replays from scratch and rewrites** the snapshot, so a backfill
  advances it by itself and a retry cannot read what its first attempt wrote. `refit: true` replays from scratch
  whatever the input. The training config and the serving config share the directory (the plan hash ignores
  `fit.artifact`, as it does for every fit). A serving run over a short input **without** a snapshot would replay
  from the prior and write that as the pool's snapshot: `require: true` fails such a pool instead (its rows go to
  the failure output, or the job fails under `failFast`) — set it on the serving config. A row whose window near
  edge lies before a continued snapshot's last contest reads a state that already holds contests it should not
  see: such rows are counted (`feature/ratingSnapshot_<state>_rowsBefore`, a warning per pool in the log) and
  never repaired. The info `sequence.rating.artifact` describes the arrangement; a sequence block accepts no other
  `fit` setting (`sequence.fit`). A snapshot is one file per pool, so the input must stay in the global window (no
  windowing `strategy`): a windowed input is rejected when the pipeline is built. The file is streamed (no copy of
  the whole pool on the heap), one line per player.
- **Strictly past, and only what is known.** The contests sharing the row's time are never visible, and the
  window is shifted by the outcome's availability like any sequence column: a contest enters the ratings once
  its outcome is available at the row's `computeAt`. The entity's `minInterval` does not absorb that shift —
  the other players' contests fall inside it.
- **One replay per pool.** An update reads the ratings the earlier contests left, so the contests must be
  folded in time order by one replay: the columns run under the **global key** (hint
  `sequence.rating.globalKey`; a single worker thread, memory = one rating per player **plus** the pool's rows
  still inside the window shift — the replay only folds a contest once its outcome is available, so a long
  availability lag times the whole pool's row rate is what sizes the worker). When the contests fall
  into independent pools, split them with `windows: [{filter: "category = $self.category"}]` on a pre-event
  field — it becomes the partition key and each pool is replayed on its own. To keep the rating over everything
  next to the pooled one in the same block, name the pooled window: `windows: [{}, {filter: "category =
  $self.category", as: byCategory}]` (unnamed, both are `all`). Nothing else is a window here: an
  update cannot be taken back, so `maxAge` / `maxEvents` / any other filter are rejected
  (`sequence.rating.window`); `tau` is what ages an old rating. The result never depends on the row order: within
  a contest the changes are computed from the pre-contest ratings, and the contests held at one event time are
  applied in the order of their context key.

#### Field size and the default parameters

- **Field size decides what the uncertainty is worth.** The default parameters are the customary ones of these
  models, which come from games of a handful of players; in a large field both Bayesian updates still follow
  the paper to the letter, but behave differently. What one contest of `k` fresh players does to the winner's
  `mu` and to `sigma` (8.33 before) — `bradleyTerry` moves every player's `sigma` alike, `plackettLuce` by the
  place, so there the winner's and the last player's are given:

  | `k` | `bradleyTerry` winner / `sigma` | `plackettLuce` winner / `sigma` (winner – last) |
  |---|---|---|
  | 2 | +2.6 / 8.07 | +2.6 / 8.07 |
  | 4 | +7.9 / 7.50 | +2.8 / 8.26 – 8.08 |
  | 8 | +18.4 / 6.22 | +2.3 / 8.32 – 8.18 |
  | 16 | +39.5 / 1.89 | +1.7 / 8.33 – 8.25 |

  `bradleyTerry` adds up the `k − 1` pairs of every player, so in a large field one contest moves `mu` by
  several prior standard deviations and collapses `sigma`; with the small default `tau` it never reopens, and
  **the first contest decides the rating** for good. A larger `beta` softens both without curing either
  (`beta: 2 · sigma` at `k = 16`: `sigma` 7.8 and a move of +19.8, still 2.4 prior standard deviations).
  Above some eight players choose the pairing instead: **`pairs: mean`** divides the sums by the number of
  opponents — a contest weighs like one game whatever the field (at `k = 16`: winner +2.6, every `sigma` 8.07,
  the two-player values), the normalisation `elo` applies to `kFactor` — and **`pairs: adjacent`** is the
  paper's partial-pair update: a player meets its rank neighbours only (the opponents sharing its outcome and
  those at the nearest better and the nearest worse one), so fresh equals in the middle of the field do not
  move in their first contest (ends ±2.6 / 8.07, middle 0 / 7.79) and the ratings separate over the following
  ones. Both keep `sigma` a usable "how well do we know this player": it narrows by a few percent per contest
  instead of collapsing in one. `plackettLuce` and `elo` are the other way out of a large field — `elo`'s
  `kFactor` is shared over the opponents and does not grow with it either. `plackettLuce` has the opposite
  property: its normaliser `c² = Σ(σ² + β²)` grows with the field, so a contest barely shrinks `sigma` — at
  `k = 16` by 1.0% for the last player and 0.03% for the winner, and no `beta` takes the last player past 1.5%
  (the smaller the `beta` the more it shrinks: 8.22 as `beta` → 0). `mu` is a sound rating and its step decays
  only as slowly as `sigma` does, but **`sigma` is little more than a function of the contest count**: read
  `count` for "how well do we know this player", and treat `sigma` as a feature in small contests only.
  `gaussian` conditions on the whole contest at once, so a field is one observation per entry: fresh equals keep
  `1 − w · (1 − 1/k)` of their variance (`w = sigma² / (sigma² + beta²)`, 0.8 with `beta = sigma / 2`: `sigma` × 0.5
  at `k = 16`, × 0.63 at `k = 4`) and the winner's move is `w · (y − ȳ)` — the contest's spread, not the field
  size, sets it.

#### Depth of a ranking (`top`, `depthScale`)

- **Depth of a ranking (`top`, `depthScale`; `plackettLuce` only).** `plackettLuce` reads a contest as a sequence
  of choices — the first place out of everyone, the second out of the rest, … — and by default believes every one
  of them alike. Where the order behind the leaders is mostly noise (the contest is decided before those places
  are, and what happens behind says little about strength), read less of it:
  - **`top: k`** reads the first `k` places only. The entries behind still lose to each of the first `k` (they
    finished behind them) but are not ranked among themselves — the top-k likelihood, so their order does not
    reach the ratings at all. That is not the same as clamping the outcome to `k + 1` with a row op: a tie is
    still information (the tie form moves tied entries toward each other and narrows them), `top` reads nothing
    there. A tie group reaching into the depth is read whole (a place is 1 + the entries that did strictly better).
  - **`depthScale: g`** (≥ 1, default 1) makes the choice at place `q` at the scale `c · g^(q − 1)` — the
    rank-ordered logit with a scale per depth (Hausman & Ruud): between entries of equal strength a deeper place
    moves `mu` by `1 / g^(q − 1)` and narrows `sigma` by `1 / g^(2(q − 1))` of what it otherwise would (`g: 1.2`:
    the 5th place counts 48% in `mu`, the 10th 19%). The choice's probabilities are read at the wider scale too, so
    they are flatter: a lopsided choice deep in the ranking (a strong entry expectedly ahead of weak ones by a couple
    of `c` or more — small fields of well-known entries) is less predictable there, and its expected result can move
    and narrow them *more* than the plain update. The first place keeps the scale `c`, so the win probability
    `ratingProb` reads is the same.
  - Together: `top` is the hard cut, `depthScale` the soft decay above it. Two ops over the same outcome with
    different depths need their own `as`.
  - Neither is a default regulariser. Cutting the depth throws away the order behind the leaders, which in many
    fields still tells the stronger from the weaker; read less of it only where the lower places really are noise
    (a contest decided early, entries that stop competing or do not finish, a censored order). Compare the plain
    update with a few depths (the evaluation / screen transforms) rather than assuming the shallower one is safer.

#### Per-row inputs (`offset`, `offsetUnits`, `tauBy`)

- **Per-row inputs (`offset`, `tauBy`).** Two things a contest may know about a row beyond who it is:
  - **`offset: <column or baselines[].name>`** — a known shift of the row's performance, in the rating's units and
    signed like a strength (positive = expected to do better, whatever the `order`). The contest expects
    `mu + offset` of the row and rates only what is left, so a condition whose effect is known (a handicap, a
    fixed coefficient times a covariate, computed by a row op) is not absorbed into the ratings. The offset is
    never rated: `mu` stays the entity's own strength, and a model adds the row's offset back
    (`ratingProb` over a row `expr` `mu + offset`, or its `offset:` for a log-odds one, below). A row without a
    finite offset joins no contest (like one without an outcome) — give it a default in the row op if it should
    still count. All methods.
  - **`offsetUnits: logit`** (`bradleyTerry` / `plackettLuce`; default `rating`) reads the offset as a **log-odds**
    instead — a probability benchmark (a market, an earlier model) as `ln p`, computed by a row op. Each comparison
    then adds it at its own scale: `bradleyTerry` reads a pair as `σ((m_i − m_q) / c + o_i − o_q)` with the pair's
    `c = sqrt(sigma_i² + sigma_q² + 2 beta²)` (wide while either side is little known), `plackettLuce` the first
    choice as `exp((m_i − best) / c + o_i)` with the contest's `c = sqrt(Σ (sigma² + beta²))`, which grows with the
    field — the rating-units offset `c · o`, so a deeper choice under `depthScale` reads `o / depthScale^(q − 1)`. A
    rating-units offset would need that `c` multiplied in by hand, a constant that is right for one field size and
    one state of knowledge only. With `plackettLuce` and `ln p` of a win probability, the first choice is the
    benchmark times the strengths — what `ratingProb` with the same benchmark as its `offset` reads back.
    `gaussian` reads margins (give its offset in the outcome's units) and `elo` keeps no uncertainty to scale by.

    The offset's scale is yours to get right, and a wrong one does not stay in the offset. `offsetUnits: logit` takes
    the contest's scale off your hands, not the kind of outcome: a benchmark of one outcome (who wins) is not on the
    scale of another (the order of every pair — `bradleyTerry`, or the deeper choices of `plackettLuce`), so even a
    log-odds offset may need a multiplier there. Where the offset is a strong predictor, the mismatch is absorbed by
    the entities whose appearance goes with the offset — those usually favoured by it rate down when it is too
    large, up when it is too small — so `mu` becomes partly a function of the offset's level instead of a strength
    net of it. Check it on the output: within a contest, `mu` should be about uncorrelated with the offset; a clearly
    negative (or positive) rank correlation says the scale is off, and a comparison of a few multipliers says which
    way.
  - **`tauBy: <column>`** — the rated entity's drift read from the row, in place of `tau` (per contest, or per
    `tauPer` of absence): an entity whose strength is still changing (early in its career) reopens more
    uncertainty before each contest than a settled one. A row whose value is missing, negative or not finite
    drifts by `tau` (so does a value whose square overflows); an entity with several rows in one contest drifts
    once, by the largest value its rows declare; the other members of a team keep their own `tau`. Under `tauPer`
    the `sigma` a row reads
    drifts up to the row at **the row's own** value — the uncertainty its contest will start from — so the column
    must be known at the row's `computeAt` (a pre-event field). Not elo.

  ```yaml
  - {type: rating, field: final_price, context: session, order: descending, as: adj,
     offset: listing_boost,        # a row op: e.g. "0.8 * has_photos" - the fitted effect of a known condition
     tauBy: seller_tau,            # a row op: e.g. "seller_age_days < 90 ? 3 : 1"
     tau: 1, tauPer: P30D}
  ```

#### Inconsistency and warm-up

- **Inconsistency (no op of its own).** A rating keeps one `beta` for everyone; how erratic an entity is can be
  read with the existing ops as the spread of its **surprises** — the outcome against the rating's pre-contest
  expectation, in units of its own uncertainty, net of what the whole contest shared (the update itself only
  reads each outcome relative to its contest):

  ```yaml
  features:
    - name: skill
      scope: sequence
      entity: seller
      ops:
        - {type: rating, field: final_price, context: session, order: descending, method: gaussian, sigma: 40, beta: 20, as: gs}
    - name: surprise                  # (y − mu) / sqrt(sigma² + beta²); subtract the row's offset too when the rating reads one
      scope: row
      expr: "(final_price - skill_all_gs_mu) / sqrt(skill_all_gs_sigma * skill_all_gs_sigma + 400)"
    - name: net                       # net of the contest: what every row of the session shared
      scope: context
      context: session
      inputs: [surprise]
      ops: [median_diff]
    - name: form
      scope: sequence
      entity: seller
      ops:
        - {type: aggregate, field: net_surprise_median_diff, funcs: [std, count]}   # form_all_net_surprise_median_diff_std
  ```

  The surprise reads the outcome, so it and its contest-net form are intermediates; the spread is a strictly-past
  read of them. Dividing by `sqrt(sigma² + beta²)` keeps an entity that is merely *little known* (a wide `sigma`)
  from reading as erratic. For an ordinal rating (`plackettLuce` / `bradleyTerry`), the surprise is the gap
  between the outcome's and the rating's `percentile` within the contest.
- **Warm-up.** Every player starts from the prior, so over the first stretch of the input the ratings of a
  pool are close together and spread out only as contests accumulate — the distribution of `mu` (and of any
  gap between ratings) drifts until the pool has warmed up, which a model reads as a trend in time. Keep that
  stretch out of the training window, or read the rating relative to its contest with a **scale-free** context
  op over it (`zscore`, `rank`): a `gapToBest` is in `mu` units, so it drifts with the spread exactly like `mu`
  itself, and a contest whose players are all still at the prior has no spread at all (`zscore` reads null
  there). `count` tells how warm a player is; a pool split by a `$self` filter warms up per pool. The `z` func
  is the pool-wide form of that reading: `mu` standardised over the pool's rated players, so the warm-up's
  growing spread cancels out of it (null until two players with different ratings are rated). At the end of a
  pool's replay the run log prints, per rating op, `rating state of Stage<N>_sequence key=<pool> after the
  replay: <block>_<window>_<segment>: pool <entity>: players=<n> contests/player median=<m> max=<k> mu
  mean=<..> sd=<..>` — one entry per member entity of a team, joined by `; ` (`pool <players>` for a rating
  without a team) — which says how warm each pool got over the input (the state as the pool's last row read
  it: the contests the window shift still held back are not in it): a median of a few contests per player
  means the pool is still near its prior, and a team's member pools warm up at different speeds.

#### Teams, components and shared members (`with`)

- **Teams (`with`).** A rating gives the whole result of a row to the one entity it rates, so an entity that
  always appears in company — an agent selling for sellers, a driver in a car — is rated for the company it
  keeps: its rating is mostly theirs. `with` rates the row as a **team** instead, the block's entity together
  with other entities of the same row, each with a rating of its own:

  ```yaml
  entities:
    - {name: seller, keys: [seller_id]}
    - {name: agent, keys: [agent_id]}
  features:
    - name: skill
      scope: sequence
      entity: seller                                  # the rated player, as before
      ops:
        - type: rating
          field: final_price
          context: session
          order: descending
          as: duo                                     # required with a team
          with: [{entity: agent, mu: 0, sigma: 4}]    # or just [agent]: the op's prior and drift
          funcs: [mu, sigma, count]                   # read for every member
          team: [mu, sigma, count]                    # the row's whole strength (optional); count = this pairing's contests
  # skill_all_duo_mu / _sigma / _count              the seller — the names of a rating without a team
  # skill_all_duo_agent_mu / _sigma / _count        the agent
  # skill_all_duo_team_mu / _sigma / _count         seller + agent
  ```

  The team's strength is the sum of its members' (`mu = Σ mu_j`, `sigma² = Σ sigma_j²`, the noise `beta` once per
  team); the contest is rated between the teams exactly as between players, and a team's change is **shared among
  its members by their part of its variance** — the well-known member hardly moves, the uncertain one takes the
  update (a settled seller of `sigma` 2 next to a new agent of `sigma` 8.33 keeps 5% of it). Because an agent works
  with many sellers, what it adds beyond them separates out over the contests. Under `tauPer` every member drifts
  on its own clock, so the member that stayed away takes the larger part.
  - **A member's prior is a statement.** `mu`, `sigma` and `tau` of a member default to the op's. For a member
    that is an *effect on top of* the rated player, declare `mu: 0` and a `sigma` the size of that effect: `sigma`
    is what decides the shares (above: the seller takes `8.33² / (8.33² + 4²)` = 81% of every change while both
    are new).
  - **Read a member relative to its contest or to its pool, or read the team.** Only the sum is identified —
    every seller up and every agent down by the same amount changes no expectation — so the members' levels can
    shift against each other over a long replay. `team: [mu, sigma]` is what the contests pin down ("this seller
    with this agent"), `team: [deviation]` the same net of the priors, and `team: [count]` how many contests this
    exact team has run (a pairing's experience); a member's `mu` is comparable among the members of its entity
    at one time: feed it to a context block (`zscore`, `gapToBest`), or read `z` — `mu` standardised within the
    member's pool of rated players, which is that comparison without the contest (a pool's shift and scale
    cancel out of it) — and `deviation`, what the contests added to the member's prior.
  - A row without one of the members' keys joins no contest and reads null for that member and for the team;
    its other members still read. **`optional: true`** on a member (`with: [{entity: agent, optional: true}]`)
    changes that for this member: a row without it is rated as the team of the members it has — the absent member
    adds nothing and is not updated — so a missing agent no longer keeps the seller out of the contest. Such a row
    reads null for the absent member, and its `team` readouts are the members it has (`team: [count]` counts
    "the seller without an agent" as a team of its own). Declare a member optional when its absence is a fact
    of the row (sold without an agent), not a data gap you would rather see as missing; the block's entity is
    never optional. A member never rated reads its prior, so a known seller with a new agent
    reads a team. A member of several teams of one contest (one agent, two listings) receives the sum of its
    shares. The rows of one and the same team are not compared with each other.
  - `plackettLuce` / `bradleyTerry` / `gaussian` only: `elo` keeps no variance to share by. The state, the stage key (global,
    or the `$self` pool) and the cost are those of the rating without a team, plus one rating per member — and,
    only when `team: [count]` is read, one counter per distinct team (every pairing the pool has seen).
  - **Components of one entity.** A member is any `entities[].name`, and an entity may take a composite key —
    so the members of a team can be *parts of the rated entity itself*: its level in this category, its pairing
    with this agent. The contest then estimates an overall level plus condition-specific offsets in one model,
    the random-effects decomposition of a mixed model:

    ```yaml
    entities:
      - {name: seller,         keys: [seller_id]}
      - {name: sellerCategory, keys: [seller_id, category]}     # the seller in this category
      - {name: sellerAgent,    keys: [seller_id, agent_id]}     # this seller with this agent
      - {name: agent,          keys: [agent_id]}
    features:
      - name: skill
        scope: sequence
        entity: seller
        ops:
          - type: rating
            field: final_price
            context: session
            order: descending
            as: parts
            with: [{entity: agent, mu: 0, sigma: 4}, {entity: sellerCategory, mu: 0, sigma: 2},
                   {entity: sellerAgent, mu: 0, sigma: 1.5}]
            funcs: [mu, sigma, count]
            team: [mu, sigma]
      - name: skill_here                                          # the seller as it stands in this category
        scope: row
        expr: "skill_all_parts_mu + skill_all_parts_sellerCategory_mu"
    ```

    A component's prior `sigma` is the size you expect that effect to be; it fixes the component's share of every
    change, so a component given too wide a prior absorbs what the others should explain. Sum the components you
    need as a row `expr` over the member columns (the `sigma` of a subset is the root of the sum of the squares);
    the identifiability note above holds between components too — `seller` and `sellerCategory` can shift against
    each other by category — so read them in sums or relative to the contest. The `count` of a pairing member
    (`sellerAgent`) is how many contests that pairing has run. A component's keys are a member's keys: a row
    with a null `category` joins no contest at all (see above), so the seller's overall level and the agent no
    longer learn from it either — add a component only where its keys are always present, or declare it
    `optional: true`.
  - **Weighted components (`weight`, `name`).** A member may count with a weight read from the row:
    `{entity: ..., weight: <numeric column>}` makes the team's strength `Σ a_j · mu_j` (variance `Σ a_j² · sigma_j²`),
    and the member takes `a_j · sigma_j² / sigma²` of the change and `a_j² · sigma_j² / sigma²` of the shrinkage.
    With a condition of the row as the weight, the member is the entity's **slope** in that condition — and
    `name:` lets the block's own entity (or any entity a second time) be such a component, under a pool and
    columns of its own:

    ```yaml
    - type: rating
      field: final_price
      context: session
      order: descending
      as: shape
      with:
        - {entity: seller, name: priceSlope, weight: start_price_z, mu: 0, sigma: 1}   # the seller's slope in the (standardised) start price
      funcs: [mu, sigma]
      team: [mu, sigma]
    # skill_all_shape_mu                 the seller's level at start_price_z = 0
    # skill_all_shape_priceSlope_mu      how much stronger the seller is per unit of start_price_z
    # skill_all_shape_team_mu            level + slope · this row's start_price_z: the strength its contest sees
    ```

    Several such members over the columns of a condition encoding (price band, region, …) are a low-rank model of
    the entity's condition-specific strength with the conditions known — the per-entity loadings are what the
    contests estimate. Centre / standardise a weight: a slope identifies the change *across* its values, and the
    level reads the strength at weight 0. A weight of 0 counts nothing of the member in that row (it is not updated
    and the contest is not in its `count`) but keeps it in the team's identity — the same entities at weights 0 and
    0.5 are one team for `team: [count]`; a member of weight 0 needs no key. A missing weight is a missing member
    (the row joins no contest, or — `optional: true` — the member is absent). Two members of one entity with the
    same weight (or both unweighted — the block's entity is one, unweighted) always move together and neither is
    identified: a repeat of an entity must count with a weight of its own (`sequence.rating.with`).
    The weight is read from the row by the team readouts too (the strength *this* row's contest will see), so it
    must be known at the row's `computeAt`. Within one contest a slope and the level it belongs to move together
    (each takes its share of the row's change); they are told apart across the entity's contests at different
    values of the weight — an entity always seen at one value never learns its slope beyond the prior. The slope's
    `sigma` says how far that went: a slope whose `sigma` has barely narrowed from its prior has learned nothing
    yet, and its `mu` is noise around the prior — read it (or let a model read it) only together with that `sigma`,
    or not at all where most entities stay near the prior (an entity seldom seen under different values of the
    weight, or a condition that another component already captures).
  - **Shared members (learned coefficients).** A member with a `name` and a `weight` but **no `entity`** is one
    rating for the whole pool, entering every row with the row's weight — a coefficient of a condition, learned
    from the contests alongside the ratings instead of fixed in an `offset`, so that the condition is kept out of
    the entities' ratings:

    ```yaml
    with:
      - {name: priceEffect, weight: start_price_z, mu: 0, sigma: 0.5, tau: 0.01}   # skill_all_<as>_priceEffect_mu
    ```

    It is one coefficient, not a member of every row's team: every row of a contest carries it, so the rows are
    correlated through it. `gaussian` conditions on it exactly — the shared members and the contest's common shift
    jointly, then each team given them; `plackettLuce` / `bradleyTerry` rate the teams with it at its mean and take one
    Laplace step for all the shared members of the op together — the contest's gradient and information along their
    weights, cross terms included, so two members on correlated weights share an effect instead of each taking it
    whole. Contests read
    strengths only relative to each other, so a shared member learns only from contests whose rows **differ** in
    its weight: a weight equal on every row of a contest teaches it nothing — its mean stays, and its `sigma` only
    takes the drift of that contest (none under `tau: 0`). Its prior
    `mu` defaults to 0 (no effect — not the op's `mu`, which is a player's level); its prior
    `sigma` is how large you expect the effect to be (in the rating's units per unit of weight). Its `tau` defaults
    to the op's — a player's drift, rarely the right size for a coefficient: declare it (below). A missing weight is
    a missing member (the row out, or absent with `optional: true`). Its readouts are the same on every row; `z` is
    null (a pool of one). A row's `team: [sigma]` includes `weight² · sigma²` of each shared member — the uncertainty
    of that row's strength —, but that part is common to every row of the contest and cancels between them: summing
    the rows' `team_sigma²` (as a `ratingProb` over them does) overstates the uncertainty of their comparison.

    **It is filtered with the ratings, not fitted to them.** Every contest updates the coefficient given the
    entities' ratings of that moment, and no covariance is kept between the coefficient and the entities. Early in a
    replay the entities are still near their prior, so a weight that goes with strength (a handicap assigned by
    ability, a condition the stronger entities meet more often) takes in the strength the ratings do not hold yet;
    once the ratings have learned it, the coefficient keeps being pulled back, slowly, because its `sigma` has
    narrowed by then. Two consequences:
    - **Its `sigma` is not the uncertainty of the estimate.** It is the filter's, given the ratings as they stood,
      and narrows with every contest whatever the coefficient still has to unlearn: over a long replay the mean can
      keep moving by many times its `sigma`, and replays over different spans (a short input that starts every entity
      from its prior, a long one) can give coefficients of different size or even sign.
    - **`tau: 0` freezes the warm-up.** A coefficient that never drifts weighs the warm-up contests like every later
      one for good. Give it a small `tau` — under the op's `tauPer`, a drift per period: `tau: 0.01` with `tauPer:
      P30D` lets it wander about `0.01 · sqrt(12)` ≈ 0.035 a year — so it follows what the contests say now and
      forgets the warm-up; or read it only after the pool has warmed up (*Warm-up* above). Without `tauPer` the
      drift is per contest, and a shared member takes part in **every** contest of the pool (those that teach it
      nothing included), not in one entity's few: `tau: 0.01` over 2,500 contests adds `0.01 · sqrt(2500)` = 0.5,
      a whole prior `sigma` — size a per-contest `tau` by the number of contests of the pool, or use `tauPer`.

    So a shared member is for **removing** a condition from the ratings: the entities are rated net of what the
    condition explains in each contest, and the coefficient's readout is the filter's working value, not the
    condition's effect. To estimate the effect itself, fit it outside the rating (or let the downstream model read
    the condition next to the ratings) and, where the ratings should be net of it, pass the fixed coefficient times
    the condition as the `offset`.

#### Rating diagnostics

- Diagnostics: `sequence.rating.with` (a member that is no `entities[].name`, the block's own entity or a member
  name used twice — without a `name:` of its own —, a member named `team`, a weight that is not a numeric column, a
  shared member without a weight or under an entity's name, a member's unknown key or invalid prior, `elo` or `poisson` (attack and defence per player: no team), no `as`, `team` without `with`
  or with an unknown readout; as an info it describes the team), `sequence.rating.shared` (info: what a shared member
  learns from, and how each one drifts — `tau 0` or the op's undeclared `tau` named), `sequence.rating.context`, `sequence.rating.method`,
  `sequence.rating.order` (unknown, or `ascending` under `poisson`),
  `sequence.rating.func` (unknown, `sigma` under elo, `attack` / `defence` outside `poisson`), `sequence.rating.parameter` (a parameter of the other
  method family — `beta` under `poisson`, `rho` / `covariance` outside it or both non-zero at once (a declared 0 is the independent model), `rho` outside (−1, 1), a negative
  `covariance` —, a non-positive `sigma` / `beta` / `kFactor` / `scale`, a negative `tau`, `pairs` outside
  `bradleyTerry` or unknown — `gaussian` conditions on the whole contest —, a `tauPer` that is not positive or comes without `tau`,
  `top` / `depthScale` outside `plackettLuce`, a `top` that is not one integer place >= 1, a `depthScale` below 1,
  `tauBy` under elo), `sequence.rating.offset` / `sequence.rating.tauBy` (not a numeric column or baseline),
  `sequence.rating.gaussian.units` (error: `gaussian` without `sigma` or `beta` — a margin model has no scale of its
  own; declare them in the outcome's units), `sequence.rating.poisson.intercept` (hint: a `poisson` op without an
  `offset` — the rate has no intercept, so a typical score far from 1 belongs in the offset as its `ln`),
  `sequence.rating.window`, `sequence.rating.as` (two rating ops of one block resolve to the same column
  segment with different parameters — they would share one running state; name them apart with `as`).

### Static fits and artifacts (fit.mode static)

```yaml
  fit:
    mode: static                                  # statistics fitted on the whole input, applied by lookup
    artifact: {uri: "gs://bucket/features", refit: false}
```

`expanding` (default) recomputes the statistics at every row from strictly-past, already-available
contributions and is the leak-safe choice for training backfill. `static` fits each lattice level once
over the whole input (windows are ignored) and applies it to every row as a pure map — rows then see
their own outcome, so use it for serving / offline analysis, not for training. A block that reads such a
column from past rows (a sequence `lag` / `aggregate`, an expanding or forward encoding taking it as a target)
inherits the caveat — every past row's value was fitted with the later targets, the reading row's own included —
and the plan warns (`fit.mode.static.past`; fit the block `forward` for a history that holds in training). The same holds for
a `fold` fit taking it as a target: leaving the row's own fold out does not take the row's target out of the other folds'
values, so it warns as well (fit both blocks `forward`). A `fold` fit grouped by an entity (`fit.groupBy`) read from a
history keyed by that entity is not warned: every past row shares the reading row's fold, whose targets its values leave out. With `artifact.uri` the
fitted statistics are written to `<uri>/<planHash>/<block>.avro` (+ `<block>.manifest.json`); the plan
hash covers the spec and the sources contract (everything except `fit.artifact` itself), so any change
produces a new directory. The manifest also records the `varianceComponents` pseudo-counts (`lambdas`,
per level; a fully shrunk level's infinite λ appears as the string `"Infinity"`) derived from the persisted
statistics, so a run's shrinkage can be audited. `artifact.id` pins an explicit version directory instead of the hash. When an artifact
for the current plan hash already exists it is loaded at worker setup instead of re-fitting (`refit: true`
forces a new fit) — this is the serving path: the same config, run on request data, applies the fitted
statistics without any history. Streaming runs require an existing artifact. Paths use the Beam
filesystems (`gs://`, `s3://`, relative local paths).

### Forward block fits (fit.mode forward)

```yaml
  fit:
    mode: forward
    blocks: {size: P90D}                          # or {bucket: year | quarter | month | week | day}; default P90D
    minBlocks: 1                                  # rows with fewer preceding blocks (with data for the key) read nothing
    minHistory: P180D                             # alternative to minBlocks: the minimum history, rounded up to blocks
    minRows: 200                                  # smooth / svd / quantileTransform / spectralEmbedding: a fit over fewer rows is not solved
    align: procrustes                             # svd / spectralEmbedding: procrustes (default) | sign | none — see "Alignment of forward fits"
    window: P2Y                                   # optional: a row reads the blocks within this range only (rounded up to blocks)
    artifact: {uri: "gs://bucket/features"}       # optional: the whole-input totals, for a static serving run
```

`forward` is the time-series counterpart of `fold`: every row reads the statistics of the **complete time
blocks whose targets are known at predictAt**, and nothing from its own block — a stepwise `expanding`
(the statistics move at block boundaries) that is computed as a parallel Combine per (key, block) plus a
per-key prefix over blocks instead of a time-ordered replay per key. The single-threaded global-level
stage of an expanding lattice disappears (`encoding.globalKey`), and unlike `fold` no later row leaks
into the statistics. Per level, a block is usable when its end is at or before `predictAt(row) − lag`,
`lag` being the target's availability delay after its event (settlement + ingestion; an attribute-only
level has none), so a fresh outcome never enters a block early. `minBlocks` makes rows with a short
history read nothing (`count` reads 0, the other statistics null); `minHistory` says the same as a duration
(rounded up to blocks; an explicit `minBlocks` wins). Windows: a keySet's `maxAge` is rounded up to
whole blocks (`fit.mode.forward.window`), `maxEvents` / `filter` are ignored (`fit.mode.forward.windowIgnored`);
`fit.window` is the block-level default range for keySets that declare no `maxAge` (a rolling fit —
the usual choice under drift, where `expanding` statistics go stale) and the range of a forward `svd`.
Sufficient statistics only (count / sum / mean / rate / std; `quantile` / `distribution` are expanding
only, `encoding.stat.static`). With `weights: varianceComponents` the pseudo-count λ is estimated per
block from the keys' statistics up to that block, and recorded per block in the artifact manifest
(`lambdasByBlock`). Block size trades staleness against stability: yearly blocks leave the first year
empty and miss within-year drift, `P90D` is a good default; `blocks.bucket` gives calendar alignment
(UTC). The `blocks` / `minBlocks` / `minHistory` / `window` settings are part of the plan hash. Batch only.

`minBlocks` / `minHistory` count blocks, not rows — and blocks are cut from the epoch, so the input's first block is
usually a fraction of one, and on a sparse key (a field that is mostly null) even a full block may hold a handful of
rows. **`minRows`** is the floor in rows for the lookup fits (`smooth`, `svd`, `quantileTransform`, `copula`,
`spectralEmbedding`; a block's own `fit.minRows` wins over the top-level one): a fit — one window's under `forward`,
the whole input's under `static` — that fewer rows contributed to is not solved, and the rows that would read it
read null. It counts the rows that entered the fit (a key and a target for a curve, a complete vector for svd, a
non-null value for a quantile transform, a value with at least one previous value for an embedding). Default: a
`smooth` needs one row more than it has coefficients (`segments + degree + 1` — with fewer the penalty alone decides
the curve, and with exactly as many the unpenalised fit interpolates the rows, leaving no residual degree of freedom
to estimate the noise from), a `copula` one more than its inputs; the other types have no floor. `minRows: 0` switches it off. The run log counts the change points it
emptied (`forward fit over … change point(s), n of them with fewer than fit.minRows …`). Encodings ignore it: a thin
level is shrunk towards its parent instead (`encoding.fit.minRows` warning on a block that declares one). Part of the
plan hash when declared. A fit the floor empties writes no artifact, so a later run with enough rows still fits.

**`align`** decides how the consecutive fits of an `svd` / `spectralEmbedding` block are brought into one coordinate
system (`procrustes` by default) — see *Alignment of forward fits* under *SVD / PCA*; the other fits have no such
freedom and ignore it (`<type>.fit.align` warning on a block that declares one).

A `type: svd`, `type: quantileTransform`, `type: smooth`, `type: copula` or `type: spectralEmbedding` block inherits this `mode` unless it declares its own (see *SVD / PCA*,
*Quantile transform*, *Smooth curve* and *Copula*), and so does a `type: factorization` block (which also inherits a top-level
hash `fold`, see *Factorization*); `discretize` is always static and is unaffected.

### Out-of-fold fits (fit.mode fold)

```yaml
  fit:
    mode: fold
    folds: 5                                      # default 5
    groupBy: seller                               # fold unit = this entity's keys (optional)
    artifact: {uri: "gs://bucket/features"}       # optional: the whole-input statistics, for a static serving run
```

`fold` fits the same lattice statistics as `static` over the whole input but applies to every row the
statistics **without the row's own fold** (cross-fitting): the row's fold is a deterministic hash of
its fold unit — the `groupBy` entity's keys, or, without `groupBy`, the row identity
(`time.field` + `time.orderTieBreak`; `time.field` alone when no tie-break is declared, with a warning —
rows sharing a timestamp then share a fold).
Rows whose fold-unit fields are null get the full statistics. Unlike `expanding`, the other folds contain
rows *after* the current one, so this is the classic target-encoding cross-fit for i.i.d. training data,
not a time-ordered backfill; when a key set's key derives from a past outcome, `fit.groupBy` is
required so that an entity's own rows never leak across folds. Windows are ignored as in `static`.
With `artifact.uri` the whole-input (not out-of-fold) statistics are persisted exactly as `static`
would; pin the version with `artifact.id` so a serving config with `mode: static` (a different plan
hash) loads them. A fold run itself always re-fits (it needs the per-fold tags, which an artifact does
not hold).

**Time folds (`fold: {by: time}`).** Hash folds mix every period into every fold, so a row's out-of-fold statistics
still contain its neighbours in time — the rows whose labels describe the same days. With `by: time` every time block
is a fold:

```yaml
  fit:
    mode: fold
    blocks: {bucket: month}                       # the folds (as fit.mode forward: bucket or size, default P90D)
    fold: {by: time, purge: P20D, embargo: P7D}
```

- A row in block `b` reads the statistics of the whole input minus the blocks `[b − purge, b + purge + embargo]`: its
  own block, the **purge** on both sides of it (the rows whose label window overlaps the row's — a label window
  overlaps its neighbours before *and* after it) and the **embargo**, an extra buffer after the purge (e.g. for
  serially correlated features). Both are rounded up to whole blocks (`purge: P20D` with 7-day blocks leaves 3 blocks
  out on each side); a calendar bucket counts its shortest length (28 days a month, 90 a quarter, 365 a year) and
  blocks on a calendar clock (`blocks: {size: <ticks>, clock: <name>}`) the clock's shortest tick spacing, so the
  range never falls short. Declaring an `embargo` only widens the range — it never replaces the purge.
- `purge` defaults to the horizon of the label the target reads — a `direction: future` column, directly or through a
  row expression (info `fit.fold.purge`); other targets default to no purge. `embargo` defaults to none.
- A row leaves out `2 × purge + embargo + 1` blocks. When that is more than half of the input's blocks the
  out-of-fold statistics read a minority of the data: the engine logs a warning and counts the rows in the counter
  `feature/timeFold_<level>_excludedOverHalf` (the input's block span is only known at run time) — use smaller blocks
  or a shorter purge / embargo.
- **`until: <instant | date>`** (`2025-06-30`, `2025-06-30T00:00:00Z`, or a zone-less `2025-06-30T00:00:00`; all UTC) ends the training period: the cross-fit
  runs within the blocks up to the block of `until` (a training row reads the other training blocks minus its purge /
  embargo range, never a later block), and a row of a later block reads **forward** — the blocks before its own whose
  targets were known at predictAt (the block that ends before `event + predictAt offset − the target's lag`, as
  `fit.mode: forward` reads; no window, no `minBlocks`). One batch thus yields the out-of-fold values of the training
  rows and the walk-forward values of the evaluation rows, without the evaluation rows reading later outcomes; λ
  under `weights: varianceComponents` is estimated on the training period. The artifact keeps the whole-input totals.
  Choose the blocks with the purge in mind: both round up to whole blocks, so a 7-day purge on month blocks leaves
  whole months out — make the blocks about as long as the purge (weekly blocks for a 7-day purge).
- `folds` and `groupBy` do not apply (every block is a fold); `purge` / `embargo` / `until` without `by: time` are
  ignored with a warning (`fit.fold.ignored`), `by` is `row | time` (`fit.fold.by`), a negative `purge` / `embargo`
  is an error (`fit.fold.negative`), a malformed `until` is `fit.fold.until`. `estimator: joint` solves hash folds only
  (`fit.fold.time.joint`). A keySet key derived from a past target stays an error (`fit.groupBy.required`) — the
  entity's rows in the other blocks carry this row's outcome in their key, and `groupBy` does not help here: use
  `by: row` with `groupBy`.
- Like every fold the result is a cross-fit (later blocks are read), batch only; the per-block statistics are one
  parallel Combine per (key, block), as in `fit.mode: forward`, and an `artifact` holds the whole-input totals.
- **What a cross-fit value varies with inside a key.** A row reads the key's total minus the blocks it leaves
  out, so two rows of one key differ only by the outcomes of their excluded ranges — and a row's own outcome
  is in its excluded range. Within a key the value therefore moves *against* the row's own outcome: the
  leave-one-out target-encoding leak, which the purge does not remove (it widens the excluded range, the own
  row stays in it). It is strongest for keys whose mean barely moves over the input (many rows, a stable
  rate), where the within-key variation is little but this reflection, and it is there with hash folds too.
  A model that identifies the key through other columns can learn it on the training rows and pay for it on
  rows that lack it. Under `until` that is exactly the split: the training rows are cross-fit, the
  evaluation rows forward, so **training and evaluation see two different distributions** (the plan says so,
  info `fit.fold.until.crossFit`). When the column must behave the same on every row — a model trained and
  evaluated in time order — use `fit.mode: forward` (or the expanding default); `until` serves the case where
  out-of-fold training values are wanted *and* an honest walk-forward evaluation from the same batch.

### Factorization (population, type: factorization)

```yaml
  - name: fm
    scope: population
    type: factorization
    variant: fwfm                                 # fm | fwfm (field-pair weights r_fg; bayesian is v2)
    fields: [seller_id, category, condition_grade, {field: start_price, numeric: true}]   # ≥ 2; categorical, or numeric (below)
    latentDim: 8
    task: {target: sold, offset: market}          # target: <field> (alias field) or expr: <numeric expr>, optional baseline offset; loss (below)
    # linear: false                               # fit no per-value weight w (interactions only, over an offset that carries the main effects)
    fit: {mode: forward, blocks: {size: P30D}, artifact: {uri: "gs://bucket/features"}}   # static (default) | forward | fold
    als: {epochs: 200, reg: {linear: 1, factors: 10}, tol: 0.0001, seed: 0}   # reg: one number, or per part (below); epochs: the cap under tol
    outputs:
      - {pair: [seller_id, category], as: fm_seller_category}   # r_fg · ⟨v_f[x_f], v_g[x_g]⟩
      - {embedding: category, as: cat_emb, dims: 4}            # cat_emb_0 .. cat_emb_3
      - {pair: [seller_id, start_price], as: seller_price, perUnit: true}   # a numeric pair per unit: the seller's price slope
      - {between: {left: [seller_id, category], right: [condition_grade]}, as: seller_side_grade}   # Σ of the cross-side pairs
      - {count: seller_id, as: seller_rows}                    # training rows with the row's seller (int64)
      - {between: {left: [seller_id], right: [category]}, as: seller_cat, variance: true}   # + seller_cat_var (below)
      - {sum: true, as: fm_linear}                             # w0 + Σ w + Σ pairs (without the offset)
      - {fitBlock: true, as: fm_fit_block}                     # forward: the change point of the model the row reads (int64)
      - {trainRows: true, as: fm_train_rows}                   # the training rows of that model (int64)
```

`ŷ = w0 + Σ_f w_f[x_f] + Σ_{f<g} r_fg ⟨v_f[x_f], v_g[x_g]⟩`, fitted by alternating least squares (closed-form
ridge update per parameter). The fit is a function of the training rows and the seed: the rows are put in a canonical
order before it, so the order a runner delivers them in does not change the model. Every training set is gathered
on one worker, so it must fit in memory. A pair score is non-null whenever both values were seen in the fit — also
for a pair that never occurred together: that is what the low-rank model adds over an encoding of the cross, which
falls back to its parent for an unseen pair. A value the fit never saw yields null `pair` / `embedding` outputs and a
`count` of 0 (the `sum` still adds what the known fields contribute); a null value yields a null `count`. `count` is the
number of training rows that carried the row's value in the model the row reads — the support behind its factors.
`fitBlock` and `trainRows` (default names `<name>_fit_block` / `<name>_train_rows`) describe the fit itself, so the split between fitting and applying can be checked from the
output alone: `trainRows` is the model's training rows (the rows a contest loss learns from; null where the row reads
no model, or the model comes from an artifact written before the count was stored), and `fitBlock`, under `fit.mode:
forward`, the time block the model was fitted at — it read the blocks up to and including it, never a later one (with
`window`, the fit reads the last `window` of them, but a warm start carries values from the fits before, which read
older blocks). Block indices count as the engine does: `size: P30D` →
`floor(epochMillis / size)`, `bucket: month` → `year · 12 + month − 1` (`quarter` → `year · 4 + (month − 1) / 3`, `year`
→ the year, `week` / `day` → whole weeks / days since the epoch, UTC — so weeks start on Thursday, as 1970-01-01 did,
not on a `DATE_TRUNC(WEEK)` Sunday or an ISO Monday), a calendar clock → the tick ordinal divided by
`ticks`. A row may read a model fitted at block `b` only when `b` ends by its `predictAt` minus the target's
availability lag, i.e. `fitBlock < block(eventTime + predictAt − lag)`. `fitBlock` is null outside `forward` (warning
`factorization.outputs`). The
artifact (`<planHash>/<block>.fm.avro` with the per-value counts + manifest with the fwfm `pairWeights` ranking) holds
the whole-input model and is written and reused like the static encoding artifacts.

#### Regularization (`als.reg`, `als.regScale`, `fields[].reg`)

**Regularization (`als.reg`, `als.regScale`, `fields[].reg`).** Every parameter θ takes the step
`θ += (g − λ θ) / (H + λ)`, where `H` is the curvature of the loss summed over the training rows that carry θ and λ is
the ridge — an **absolute** amount added to that sum, not a per-row penalty as in the SGD implementations of
factorization machines (libFM's reg0 / regw / regv). What a λ does depends on what it is compared with:

| loss | `H` of a value's parameter | λ reads as |
|---|---|---|
| `squared` | its training rows (times `u²` for a numeric field) | λ pseudo-rows at 0: a mean over `n` rows is shrunk by `n / (n + λ)` |
| `logistic` | `Σ p (1 − p)` over its training rows (≤ 1/4 each) | the same, in units of that information |
| `plackettLuce` / `softmax` | `Σ p (1 − p)` over its choices (small in a large field, where every `p` is small) | the same |

So `reg: 0.01` on a seller with 1,000 training rows is no regularization at all, and the default (0.01) is a
placeholder, not a recommendation — choose λ on the walk-forward loss (`fit.mode: forward`). The plan reports the
ridge in effect (info `factorization.als.reg`).

- `reg: <number>` — every parameter (default 0.01).
- `reg: {bias, linear, factors, pairWeights}` — per kind of parameter: the global bias `w0` (a contest loss has none),
  the per-value weights `w`, the latent factors `v`, and fwfm's field-pair weights `r_fg`; an omitted part takes 0.01.
- `fields: [{field: seller_id, reg: {linear: 10, factors: 100}}, ...]` — a field's own linear / factor ridge (a number
  sets both; an omitted part takes the block's). A field with few rows per value (an id) usually needs a stronger
  ridge than one with many (a category).
- `regScale: perRow` multiplies the λ of a value's weight and factors by the value's training rows: every value is then
  shrunk by about the same proportion whatever its count — the per-row reading. Under `squared` that proportion is
  `1 / (1 + λ)` for a categorical value's weight `w` (its slope is 1 on every row); a factor's slope is the other
  fields' factors, mostly well below 1, so the same λ shrinks it far more (`H / rows / (H / rows + λ)`). The bias `w0`
  and fwfm's `r_fg` are not per value — one parameter shared by (nearly) every row — and keep their λ as it is: scaled by
  every row it would pull the whole prediction towards 0 (a constant target of 100 read as 75 at λ = 1). `absolute`
  (the default) shrinks a rare value more than a frequent one: a fixed prior per value, the Bayesian ridge.

Why the factors want a ridge of their own: a pair of two fields whose combination nearly identifies a training row
(an entity × entity pair seen once or twice) can memorize the training targets when its factors are weakly penalized
— the training loss falls far below the uninformative level, and under a contest loss the scores grow to tens
(probabilities pile onto one entry). One λ for everything cannot avoid it: large enough to stop the memorizing, it also
drives every factor to 0 — 0 is a fixed point of the factor update (once one field's factors are 0 the others get no
slope from it), so the factors collapse together at some λ — and below that the pairs memorize. A strong `factors`
ridge with moderate `linear` keeps the main effects and only the part of the pairing that the data supports. Under
`plackettLuce` / `softmax` the linear (when fitted) and factor ridge of every field must be > 0 (error
`factorization.als`).

#### Fit modes of a factorization (`fit.mode`)

**`fit.mode`.** Under `static` (the default) every row reads the model fitted on the whole input — its own target
included, so use it for serving and analysis, not for training rows (the plan says so, `fit.mode.static`). The two
refitting modes give training rows values fitted without their own target:

- **`forward`** fits one model per time block (`fit.blocks`, `minBlocks`, `window` / `minHistory` as in *Forward block
  fits*) over the complete blocks whose targets are known at `predictAt`; a row reads the model of the last such block
  (null before `minBlocks`). Each fit starts from the one before it and runs `als.warmEpochs` epochs (default half of
  `epochs`, rounded up — all of `epochs` under `als.tol`; `fit.warmStart: none` fits each from scratch with `epochs`).
  **Without `als.tol` a warm start changes the result, not only the cost**: a fit that has not converged after its
  epochs stops wherever the previous fits left it, so the same block reads different values with finer blocks (more
  fits before it) or without the warm start. Under `als.tol` every fit runs until it converges (the epochs are a cap),
  and the warm start only shortens it — up to `tol` for a convex fit (squared loss, factors held at 0 by their ridge);
  a factorization is not convex, so two starts can still settle in different optima, and the scores of a
  well-regularized fit move least. A run costs roughly
  `epochs · N₁ + warmEpochs · (N₂ + N₃ + …)` row passes, `Nᵢ` the rows of the i-th fit's window — measure it on a
  subset before a long history. The forward blocks of a step are fitted in parallel, a block on one worker; without
  a warm start that worker's cores run its change points in parallel too (handed out in time order, the models
  unchanged), with one they run one after another. Blocks that read the same examples — the same fields, target,
  offset, contest and blocks, whatever their ridge, size, epochs or warm start (a grid of settings over one task) —
  share one extraction of the examples and one join; each block still gathers its own copy of them (one shuffle of the
  examples per block). `fit.minRows: n` leaves a fit over
  fewer than `n` rows unsolved (its rows read null). Under `window`, a value with no row in the window leaves the fit,
  but a warm-started fit starts the values in it from the fit before, which read older blocks: with few `warmEpochs`
  that start still shows; `fit.warmStart: none` gives fits that read the window alone. Each change point's model is
  handed out as soon as it is fitted and joined with the rows that read it (the rows are grouped by change point), so
  a worker applying the models holds, per change point it serves, the models of that change point only — one per
  block over the same examples, never every change point's — a model is values × (k + 2)
  × 8 bytes (a million values at k = 8 is ~80 MB) — at the price of one more shuffle of the rows per set of blocks
  over the same examples. A worker applying a set holds one model per block at a time, so a grid of ten settings over a
  large vocabulary holds ten. A worker fitting holds at most twice its cores of models fitted ahead of the ones handed
  out, however many blocks it fits at once (a model or two per warm-started block), and a copy of the examples per
  block it fits, where the runner streams a step's outputs as they come (Dataflow); a runner that buffers them until
  the step returns (the DirectRunner, possibly Spark) holds every change point's model there for the length of the fit. The cost that remains grows with the change points:
  a block's fits share the cores of one worker, so with a large vocabulary keep the blocks coarse (a month, not a day). An input
  under a non-global windowing strategy, or a non-default trigger, reads the models from one side input instead (all
  of them on every worker).
- **`fold`** (`folds`, `groupBy` as in *Out-of-fold fits*; a top-level hash `fold` is inherited like a top-level
  `forward`) fits one model per fold over the other folds — from scratch, a warm start would carry the fold's own
  targets into it — one worker per fold, in parallel; the fold models reach the rows as one side input (the
  whole-input model, which only the artifact needs, is left out of it). A row reads its fold's model; a row whose fold unit is null reads
  null. With `groupBy: seller`, a seller's own value is never in the model its rows read (its `count` is 0, its pairs
  null): the pair scores then come from the other fields alone, which is what an unseen seller gets at serving time.
  `fold: {by: time}` is not implemented for factorization (use `forward`): declared on the block it is an error
  (`factorization.fit.fold.time`); inherited from the top level, the block stays static with a warning under the same
  code — its training rows then read a model fitted on their own target, so declare `fit.mode: forward` on it.
  `blocks` / `minBlocks` / `window` / `minHistory` belong to `forward` and are ignored under `fold` (warning).

Both refit modes always re-fit (the artifact holds the whole-input model only, for a static serving run). The latent
space of a refit is determined only up to a rotation — inner products, hence pair scores and `sum`, are the same in any
rotation, embeddings are not — so every refit is rotated into a reference before its embeddings are read: a forward
fit into the fit before it, a fold model into the whole-input model (`fit.align`: `procrustes` default, `sign`,
`none`; see *Alignment of forward fits* under *SVD / PCA*). An embedding column then continues across blocks and
means the same across folds. The fold rotation (k × k numbers, orientation only) is fitted against the whole-input
model, which read every fold's target; the outputs other than `embedding` never depend on it, and `fit.align: none`
keeps the embeddings strictly out of fold (each fold then has its own orientation).

#### Affinity of two sides and variance (`between`, `variance`)

**`between`** — the affinity of two sides of the row, `Σ_{f ∈ left, g ∈ right} r_fg ⟨v_f, v_g⟩ u_f u_g` over the pairs
whose both values the model knows (the sides are disjoint lists of the block's fields, each field once; the default
name is `<name>_between`, so give a second one an `as`). Put an entity and its attributes
on one side — `left: [seller_id, category]` — and a value the fit never saw drops out while the attributes still
speak for it: the affinity of a new seller is read through its category instead of being null as its `pair` is. Null
only when no cross-side pair is known. Use `count` next to it to tell how much of a side was known.

**Variance (`variance: true` on `pair` / `between` / `sum`).** Adds a `<name>_var` column holding the approximate
posterior variance of the readout. Use it to tell a firmly supported readout from a thin one, for example a `between`
read mostly through the attributes of a new entity.

How it is computed:
- Every value's factors are read as independent Gaussians around their fitted values. The variance per coordinate is
  `dispersion / (H + λ)`, the same in every coordinate:
  - `H` is the curvature of the loss along the coordinate at the last epoch, averaged over the `k` coordinates.
  - `λ` is the ridge.
  - The dispersion is the residual sum of squares over the residual degrees of freedom under `squared` loss. Those
    degrees of freedom are the rows less the effective parameters `Σ H / (H + λ)`, floored at a tenth of the rows. Under
    `logistic` and `plackettLuce` / `softmax` the dispersion is 1, because the curvature is already the information.
- The variance reaches the readout through its inner products, to first order (the delta method) and to second order.
  A pair of two values with variances `s_f`, `s_g` reads `r² u_f² u_g² (s_f ‖v_g‖² + s_g ‖v_f‖² + k s_f s_g)`. The
  second-order term keeps a pair of two thinly supported values, both shrunk towards 0, from reading as certain.
- `between` adds up its pairs, with each factor vector's gradient summed over its pairs before squaring. `sum` adds
  the weights' `u² s_w` and every pair. The bias `w0` is left out.
- A value the fit never saw (an entity without history) reads its factors' prior mean, 0, in the readout. In the
  variance it reads its prior variance `dispersion / λ`, `λ` being its field's declared ridge. So it counts its own
  uncertainty instead of dropping out of the sum, where it would read as more certain than a value seen once.
  - Under `regScale: perRow` a value without rows has no ridge, so its variance is null.
  - A missing (null) value takes no part, as in the readout.
- The first-order terms of the other values grow with the factors they multiply, so the variance is not ordered by
  support alone. It is where the thin values sit near 0, as the ridge leaves them. Read it next to `count`.
- The variance does not change under a rotation of the latent space, so the alignment of refits does not move it.
- It is null where the readout is null: a `between` with no pair of two known values, a `pair` with an unknown value.

What it leaves out:
- the correlations between parameters, including the uncertainty of the other values' factors, which a value's own
  variance is conditional on;
- the uncertainty of the ridge.

Read it as a ranking of support, not as a calibrated interval. On a synthetic FM drawn from its own prior and fitted at
the matching ridge, the measurements were:
- `(estimate − truth) / sd` had a standard deviation of 0.9–2.1 across sparse and dense designs.
- The rank correlation with the squared error was 0.2–0.4. A per-value k × k block and a propagation of the other
  values' uncertainty did not rank better.

Cost and storage:
- The fit keeps two precisions per value, so the model and its artifact grow by 2 numbers per value (`precision` in
  the Avro records). It also keeps the dispersion (in the manifest and the `__global` record) and the per-field ridges
  an unknown value reads (`__ridge` records).
- Keeping them costs no extra pass.
- An artifact written without them reads null variances.
- Info `factorization.outputs.variance`. On `embedding`, `count`, `fitBlock` or `trainRows`, `variance` is ignored
  with a warning (`factorization.outputs`).

#### Numeric fields of a factorization

**Numeric fields** — `{field: <name>, numeric: true, scale: zscore | none}` (a numeric type; an integer field is
categorical unless declared so). A numeric field has **one** parameter set `(w, v)` instead of one per value, multiplied
by the row's standardised value `u = (x − mean) / sd`: its main effect is a slope, and its pair with a categorical field,
`r ⟨v_seller, v_price⟩ · u`, is that value's own slope — a category × continuous interaction that shares the latent space
of the categorical pairs (a seller whose factors resemble another's gets a similar price slope from fewer rows). The
`mean` / `sd` are fitted from the training rows of each fit (`scale: zscore`, default; `none` uses the raw value) and
stored in the artifact (and its manifest's `numeric`), so a serving run standardises with the training values. Under
`fit.mode: forward` every change point standardises with its own rows; a warm start rescales the numeric field's
parameters by the ratio of the two `sd`s, so the fit starts from the previous slope per raw unit (a move of the `mean`
is left to the epochs). `scale: none` suits `loss: squared`, whose steps are exact; under `logistic` / `plackettLuce`
the steps are capped per parameter, so a raw value far from ±1 makes the fit overshoot or crawl (warning
`factorization.fields.scale`). A row
whose numeric value is missing (or not finite) contributes nothing for that field, as an unseen category does — that is
not the same as filling the mean. A `pair` that includes a numeric field is the term at the row's value; `perUnit: true`
reads it per unit of `u` (the slope, independent of the row's value — a row whose value is missing reads it too). `embedding` reads categorical fields only (a
numeric field's vector is the same on every row); `count` of a numeric field counts the rows with a value. A block whose
fields are all numeric is a quadratic form of the values (warning `factorization.fields.numeric`).

#### Losses and contests (`task.loss`)

**`task.loss`** — what the target is:

```yaml
    task: {target: final_price, loss: plackettLuce, contest: session, order: descending, top: 3, offset: market}
```

| loss | target | score s = offset + ŷ | outputs (`sum`, `pair`) |
|---|---|---|---|
| `squared` (default) | a value | the offset in the target's units, subtracted as it is | the target's units |
| `logistic` | a probability or 0 / 1 in [0, 1] (a row outside is not a training row) | log-odds | log-odds |
| `plackettLuce` | a place or a score within a **contest** | log-strength | log-strength within a contest |
| `softmax` | = `plackettLuce` with `top: 1`: the winner alone | | |

- **Contests** (`plackettLuce` / `softmax`): `contest` names a `contexts[].name`; the rows of one group **sharing an event
  time** are one contest, as for the `rating` op. `order` says which end of the target is better — `ascending` (default:
  a place, smaller is better) or `descending` (a score or a 1 / 0 win flag: larger is better). Places are 1 + the entries
  strictly better, so equal targets tie and are chosen from one pool (the likelihood never depends on the row order):
  a tie group of m entries is m choices from that pool (Breslow). The `rating` op's tie form weighs the group as one
  choice (1 / m each), so with ties the two likelihoods differ by that weight — a rating used as the offset is still a
  valid baseline, but the two fits are the same model only on contests without ties. The last place is never a choice
  (its entries finish there in some order whatever their scores), so a tie for last — every unsold item of a
  session, every non-finisher — orders nothing among itself. `top: k` makes only the first k places choices (the
  entries behind stay in the earlier pools: a top-k likelihood). A contest whose entries all share one place (a single
  entry, or equal targets throughout: a session where nothing sold) and a row without a contest key take no part (nor
  count towards `fit.minRows` or a `count` readout). With a 0 / 1 target and many positives per contest, Breslow
  approximates the exact "these m were picked" likelihood less well; `logistic` is the alternative. The loss sees score differences within a
  contest only: there is no global bias, a field that is constant within every contest (a key of the contest, a venue)
  gets no main effect — its pairs with the fields that vary within a contest are identified, which is where its
  information is (info `factorization.contest.constant`; a `pair` of two contest keys is warned as noise,
  `factorization.contest.constantPair`). Under `fit.mode: fold` without `groupBy` the fold unit is the contest
  (event time + its keys, the time read as epoch milliseconds as the contest is), so a contest is never split; with `groupBy` an entity's rows leave their contests, and the
  rest is ranked among itself (a Plackett–Luce order restricted to a subset is Plackett–Luce with the same strengths).
- **Offset**: `task.offset` (a `baselines[].name`) is read in **probability space** under `logistic` / `plackettLuce`
  (`offsetScale: probability`, default — `ln b` for a contest, `logit b` for logistic; a row whose offset gives no finite
  score, `b ≤ 0` in a contest or `b ∉ (0, 1)` under logistic, is not a training row) or as a score already
  (`offsetScale: score`). The outputs never include it.
- **Convergence (`als.tol`)**: with `tol: t` (in [0, 1), default 0 = off) a fit stops once an epoch moves the penalised
  objective (negative log-likelihood + ½ Σ λ θ²) by less than `t` of its value, and `epochs` / `warmEpochs` become caps.
  The coordinate steps converge linearly, so a tight `tol` can need many epochs: give `epochs` room (100s), and read
  the fit log for how many each fit took.
- **Fit diagnostics**: every fit logs one line — the block, the fit (`whole input`, `fold 3`, `forward change point
  <block> (warm start)`), training rows, epochs, wall time, the objective before / after and its last-epoch move, the
  per-unit loss (`rmse`, `logloss`, `nll/choice`) against the offset alone (ŷ = 0), the largest `|w|`, the per-value
  factor norms `‖v‖` (p50 / p99 / max) and the spread of the scores ŷ (the mean within-contest standard deviation under a
  contest loss). Three warnings, each logged per fit and counted as `feature/fm_<block>_<flag>` next to
  `feature/fm_<block>_fits`: `spread` (the scores spread by a mean within-contest sd > 5: the probabilities pile onto one entry),
  `memorizing` (`logistic` / contest: the training loss below a tenth of the offset's — the model learns the training
  rows by heart, typically a pair close to unique per row under a weak factor ridge), `unconverged` (the objective
  still moved more than 0.1% in the last epoch, did not reach `als.tol`, or is not finite: the fit diverged). The
  artifact manifest carries the whole-input fit's report as `fit` (without the wall time; a non-finite number is
  written as a string, `"NaN"` / `"Infinity"`).
- **Fitting**: every parameter takes one Newton step per epoch on the loss restricted to it (the model is linear in each
  parameter; under squared loss the step is the exact ridge solution, i.e. the alternating least squares above). Under
  `plackettLuce` / `softmax` the ridge (see *Regularization* above) must be > 0: it is what fixes what a contest cannot
  see (a contest key's main effect). The artifact manifest records the `loss`.
- **Probabilities**: the context `softmax` op over the `sum` column with the same offset turns the log-strengths into win
  probabilities within the group — the serving-side reading of exactly this model:

```yaml
  - name: prob
    scope: context
    context: session
    ops:
      - {type: softmax, field: fm_strength, offset: market, as: pWin}       # prob_pWin_softmax: market · exp(sum), normalised
```

  For a model that learns only what the main effects leave over, give it an offset that carries them and
  `linear: false` — see *Low-rank + sparse* below.

#### Low-rank + sparse

**Low-rank + sparse.** Three estimators of a pairing's effect, each with its own strength:

| term | what estimates it | strength | blind spot |
|---|---|---|---|
| main effects β (entity level, drift) | a `rating` (members), or an encoding per entity | a rating: online, contest-relative, with its uncertainty | every pairing (it has no pair term) |
| sparse pairing γ_ij (what this pair did) | a `rating` member keyed by the pair, or an encoding of the cross (shrinkage) | exact for well-observed pairs | a pair never seen together stays at 0 / its parent |
| low-rank pairing ⟨v_i, v_j⟩ (what similar pairs did) | `factorization` | non-zero for a pair never seen together, compressed | smooths away a pair's idiosyncratic effect |

They compose through baselines. **Contest** (online main effects + sparse pairing in a rating, the low-rank pairing on
top of its probability):

```yaml
entities:
  - {name: seller, keys: [seller_id]}
  - {name: sellerCat, keys: [seller_id, category]}              # the pairing as an entity
contexts:
  - {name: session, keys: [session_id]}                         # the contest of the rating and of the factorization
baselines:
  - {name: ability, expr: "contest_pRating_ratingProb"}           # the rating's contest probability
features:
  - name: skill                                                    # β + γ: the seller and the pairing, online, one contest likelihood
    scope: sequence
    entity: seller
    ops:
      - {type: rating, field: final_price, context: session, order: descending, as: parts,
         with: [{entity: sellerCat, mu: 0, sigma: 1.5}], team: [mu, sigma]}
  - name: contest
    scope: context
    context: session
    ops:
      - {type: ratingProb, field: skill_all_parts_team_mu, sigma: skill_all_parts_team_sigma, beta: 4.1667, as: pRating}
  - name: fm                                                       # ⟨v, v⟩: the low-rank affinity over what the rating explains
    scope: population
    type: factorization
    fields: [seller_id, category, condition_grade]
    linear: false
    task: {target: final_price, loss: plackettLuce, contest: session, order: descending, offset: ability}
    fit: {mode: forward, blocks: {size: P30D}}
    outputs:
      - {sum: true, as: fm_lowrank}                               # log-strength over the rating: softmax it with offset ability
```

**Batch** (main effects + the low-rank pairing first, the sparse pairing on what they leave over):

```yaml
baselines:
  - {name: lowrank, expr: "fm_rate_sum"}                          # the factorization's prediction: w0 + Σ w + Σ pairs
features:
  - name: fm_rate
    scope: population
    type: factorization
    fields: [seller_id, category, condition_grade]
    task: {expr: "sold >= 1"}                                      # squared loss: pair / sum are on the rate's scale
    fit: {mode: forward, blocks: {size: P30D}}
    outputs:
      - {pair: [seller_id, category], as: fm_rate_pair}            # ⟨v, v⟩: the low-rank affinity
      - {sum: true, as: fm_rate_sum}
  - name: affinity                                                 # γ: the cross's rate beyond the whole factorization
    scope: population
    type: encoding
    keySets: [{keys: [seller_id, category]}]
    targets: [{expr: "sold >= 1", stats: [mean]}]
    offset: lowrank
    shrinkage: {priorWeight: 20}                                   # a thin pair shrinks toward the global residual, ≈ 0
```

- The encoding's offset is the factorization's whole prediction (`sum`), so its residual carries neither the intercept
  nor the main effects: with few rows of a pair the encoding's term shrinks toward the global mean residual — about 0
  — and the factorization's pair carries the affinity; with many, the encoding adds what the low-rank pair cannot
  express. Offset by the `pair` alone, the residual keeps `w0` and the main effects and the term shrinks toward the base
  rate instead. The shrinkage must be declared (`shrinkage`): without it the term is the pair's raw mean residual,
  however few its rows. The rating's pairing member does the same online, and the factorization over its probability
  (`linear: false`) adds only the part that transfers across pairs.
- **Time honesty is the user's to keep**: the offset is read from the training rows (each row's baseline next to its
  outcome), so its own fit must not have seen an outcome the reading row may not see — that row's own included. A
  rating's readouts are pre-event by construction; a factorization that serves as an offset must be `forward`, never
  `static` or `fold`, when the block reading it trains on the same rows: a fold model read on a past row was fitted on
  the other folds, the reading row's own outcome and later ones among them. A row whose offset is null (a block before
  the first fit; for a `pair`, also a pair with an unseen value) does not train the block that reads it — `sum` (an
  unseen value drops out of it) fills more rows than `pair` for that reason.
- The scales must match the reader: a Plackett–Luce factorization reads a contest probability (`ratingProb`, a
  `share(...)` market) in probability space; an identity-scale encoding subtracts its offset as it is, so offset it
  by a squared-loss factorization of the same target (its `pair` / `sum` are on the target's scale), not by a log-odds
  or a log-strength.

### Discretize (population, type: discretize)

```yaml
  - name: price_bin
    scope: population
    type: discretize
    input: start_price                 # numeric field or feature
    method: quantile                   # quantile (tree / optimal, the supervised methods, are not implemented yet)
    bins: 8                            # and / or minSamplesPerBin: N — B = min(bins (default 10), n / N)
    fit: {artifact: {uri: "gs://bucket/features"}}   # always fit.mode static
  - name: by_price
    scope: population
    type: encoding
    keySets: [{keys: [price_bin]}]     # the fitted bins key an encoding (the fit stage runs first)
    targets: [{field: sold, stats: [mean]}]
```

Unlike the row `type: bin` (hand-written `edges`), the edges are learned from the whole input in a static
fit and applied by lookup: the interior edges are the `i / B` quantiles of the non-null, non-NaN values
(type 7; `B = min(bins, n / minSamplesPerBin)` with `bins` defaulting to 10; ties and edges at the extremes
are dropped, so discrete data can yield fewer bins than requested). The INT64 output is `-1` for a missing
value (null / NaN), `0` below the fitted minimum, `1..B` for the fitted bins (`edge <= v < next`) and
`B + 1` above the fitted maximum — the out-of-range and missing bins are categories of their own, so a
serving value the fit never saw shows up as a drift signal instead of hiding in an edge bin. (The row `bin`
numbers its bins `0..` from the count of edges below the value and has no dedicated bins; the two are not
interchangeable.) An input without a single value still fits (n = 0): every non-missing value maps to
bin 1 and the artifact is written. The values are gathered on one worker for the fit (8 bytes per row).
The artifact `<planHash>/<block>.bins.json` (edges, min, max, n) is written and reused like the other static
artifacts; `fit.cadence / window / warmStart` are accepted but ignored. For a cross key, keep the bins
coarse (4–8): the cardinality multiplies.

### Quantile transform (population, type: quantileTransform)

```yaml
  - name: price_q
    scope: population
    type: quantileTransform
    input: start_price                 # numeric field or feature
    bins: 100                          # quantile intervals of the fitted CDF (default 100)
    distribution: uniform              # uniform (default): F(v) in [0, 1] | normal: the normal score Φ⁻¹(F(v))
    # clip: 0.001                      # normal only: clamp F(v) to [clip, 1 − clip] before Φ⁻¹ (default 1e-6)
    fit: {artifact: {uri: "gs://bucket/features"}}   # fit.mode static, forward (below), or inherited from the top-level fit
```

Rank-based normalisation: the whole input's distribution is summarised by `bins + 1` knots (the type-7
quantiles at `0, 1/B, …, 1`) and a value maps to its position in it, interpolated linearly between knots —
monotone, scale-free and robust to outliers, and the same map at training and serving time. A value below
the fitted minimum reads 0, above the maximum 1 (`normal`: clamped at `±Φ⁻¹(1 − clip)`, never infinite); a
value equal to a run of tied knots (a mass point, also one sitting at the minimum or the maximum — a
zero-inflated count's zeros) reads the middle of the run's probability range; missing (null / NaN) reads
null. Like discretize the values are gathered on one worker for the fit
(8 bytes per row) and an input without a single value still fits (n = 0: every value reads null — a serving
run that loads such an artifact logs a warning). The artifact is `<planHash>/<block>.quantiles.json` (knots,
bins, n, distribution, clip for `normal`).

`clip` (normal only, `0 < clip < 0.5`, default `1e-6`): with the default the fitted minimum and maximum read
`±4.75` whatever n, and the first / last quantile interval is interpolated in *value*, not rank, so the extreme
rows become outliers of a downstream linear combination (`expr`) or `svd`. `clip: 0.001` caps the score at
`±3.09` (`0.01` → `±2.33`) and leaves every position inside `[clip, 1 − clip]` unchanged; it changes the
fitted transform, so the plan hash and the artifact directory. The clip is applied by the config that runs, not
by the artifact: a serving config that pins an artifact (`fit.artifact.id`) or loads one fitted before `clip`
existed still clamps at its own `clip`. With `distribution: uniform` it has no effect on the output but still
participates in the plan hash — the warning `quantileTransform.clip` asks you to remove it.

**Forward fit (`fit: {mode: forward, blocks, window, minBlocks | minHistory}`).** A static quantile transform
ranks every row against a distribution that includes the test period — no label leaks, but a drifting field (a
price level, a volume) is placed where it could not have been placed at the time. Under `forward` the values are
gathered per time block and the knots are fitted for every block window a row may read — the complete blocks within
`window` (all preceding blocks when absent) whose input is known at predictAt, the row's own block excluded (`fit.mode.forward`
info; an outcome input delays the readable blocks by its settlement + ingestion lag) — so training and serving see
the same walk-forward ranks. The fit is **exact**: the knots are the order statistics of exactly those values, identical
to a static fit run on them. Rows with fewer than `minBlocks` (or `minHistory`) preceding blocks read null, as does a
window holding no value. A block that declares no `fit.mode` of its own inherits a top-level `fit: {mode: forward}`
(geometry included); `fit: {mode: static}` on the block opts it out and says so (`quantileTransform.fit.mode.static`
info). The artifact still holds the whole-input knots, for a static serving run, and a forward fit is re-fitted every
run. Cost: the values still meet on one worker (8 bytes per row, as in the static fit); the knots are re-fitted once per
change point (every observed block, plus one per block leaving a `window`), each a sort of the readable values — tens
of blocks over a few million rows is seconds.

### SVD / PCA (population, type: svd)

```yaml
  - name: hist_pc
    scope: population
    type: svd
    inputs: [recent_n5_start_price_lag1, recent_n5_start_price_lag2, recent_n5_start_price_lag3]   # the vector
    # input: embedding                 # or one input field declared `type: array<float64>` in the sources contract
    rank: 2                            # score columns hist_pc_0, hist_pc_1 (default min(d, 8); required for an array input)
    center: true                       # subtract the fitted means (default true)
    standardize: false                 # divide by the fitted standard deviations (PCA of the correlation matrix; the RMS when center: false)
    outputs: [scores]                  # scores (default) | residual | residualNorm — see "Residuals" below
    fit: {artifact: {uri: "gs://bucket/features"}}   # fit.mode static, forward (below), or inherited from the top-level fit
```

The "Compress" step of the sequence frame: the vector is centred (and optionally standardised) with the
whole-input moments and projected onto the leading `rank` right singular vectors, giving decorrelated scores
ordered by explained variance (`<name>_0` carries the most) — both hold for a static fit and for a forward
fit with `fit.align: none`; under the default forward alignment the columns are a rotated basis of the same
subspace, so they are neither uncorrelated nor ordered (see *Alignment of forward fits*). The fit needs only (n, Σx, Σxxᵀ), accumulated
relative to the first vector so a large offset (epoch times, ids) does not cancel the covariance away — one
Combine over the rows, no row leaves the workers — and solves the d × d covariance on the driver for its `rank`
leading components (d = the vector length, tens to a few hundred; beyond 128 dimensions by the library
decomposition `spectralEmbedding` uses). Components of a static fit are oriented so the largest loading is positive (a
re-fit reproduces the scores). A vector with a missing component (null / NaN) takes no part in the fit and
reads null scores. An array input must have one length: vectors of another length are skipped (and read
null) and the run logs a warning — the fitted length is whichever the fit saw first, so normalise the array
length upstream; when `rank` exceeds an array's length the fit caps the components at the length, the
surplus score columns read null and a warning names the cap (for `inputs` the compiler rejects the rank). An
array input is always an input field (declared `type: array<float64>` — or another numeric element type —
in the sources contract and listed in `lineage`): no row / context / sequence op produces an array, so a
vector assembled from features uses `inputs`. A fit with fewer than two vectors has no components and reads
null everywhere (a serving run that loads such an artifact logs a warning). The artifact is
`<planHash>/<block>.svd.json` (mean, scale, components, per-component variances, total variance, n) — the
explained-variance ratio is `variances[k] / totalVariance`.

**Forward fit (`fit: {mode: forward, blocks, window, minBlocks | minHistory}`).** A static svd places every row in
a distribution that includes the test period (no label leak, but a drifting field is placed where it could not
have been placed at the time). Under `forward` the moments are accumulated per time block (one `Combine` per
block) and the components are re-solved for every block window a row may read — the complete blocks within
`window` (all preceding blocks when absent) whose inputs are known at predictAt, the row's own block excluded
(`fit.mode.forward` info) — so training and serving see the same walk-forward components; rows with fewer than
`minBlocks` (or `minHistory`) preceding blocks read null, as does a window whose blocks hold fewer than two
vectors. A block that declares no `fit.mode` of its own inherits a top-level `fit: {mode: forward}` (geometry
included), so the whole spec walks forward together; `fit: {mode: static}` on the block opts it out and says so
(`svd.fit.mode.static` info). The artifact still holds the whole-input components, for a static serving run.

**Alignment of forward fits (`fit.align: procrustes | sign | none`, svd and spectralEmbedding).** An eigendecomposition
fixes its coordinates only up to what the matrix cannot see: the sign of every eigenvector, and any rotation inside a
group of (nearly) equal eigenvalues. A static fit is solved once, so a fixed rule (the largest loading positive) makes
it reproducible. A forward fit is solved again at every change point, and there that rule is *discontinuous*: the
eigenvectors move smoothly with the data while the loading that happens to be the largest changes hands, and close
eigenvalues swap order — so, left alone, a column flips and mixes from block to block although the fitted subspace
hardly moved, and a model that splits on it across time reads noise. Under `forward` every fit is therefore brought
into the coordinates of the fit before it:

| `fit.align` | what happens to the fit of a change point | use |
|---|---|---|
| `procrustes` (default) | the orthogonal map `R` minimising `‖A R − B‖` — `A` this fit, `B` the previous (already aligned) one, paired over what they share: the loadings' dimensions for svd, the values both fits embed for an embedding | columns that continue across blocks: what a downstream model needs |
| `sign` | every column is flipped to correlate positively with its own predecessor | when each column must stay *the k-th eigenvector*; close eigenvalues still mix and swap |
| `none` | the static rule per fit | reproducing the columns of an earlier version |

`procrustes` contains `sign` (for well-separated eigenvalues `R` is a diagonal of ±1) and also undoes what signs
cannot: a rotation inside a near-degenerate eigenspace and a swap of order are orthogonal maps too. What a fit
*explains* does not change — distances and inner products between coordinates, an svd's residual and total variance
are those of the unrotated fit — but a column is then **a stable coordinate of the fitted subspace, not its k-th
eigenvector**: an svd's `variances` are the data's variance along the rotated directions (unsorted), and an embedding's
`eigenvalues` are the spectrum of the fitted components rather than one value per column (the artifact says
`alignment: procrustes`). Two properties of an unaligned svd therefore go: the score columns are **no longer
uncorrelated** with one another (their covariance is `Rᵀ Λ R`, diagonal only when `R` is a permutation of signs), and
`<name>_0` no longer carries the most variance. Both matter only to a consumer that relies on them (an unregularised
linear fit on the scores, "the first component"); a tree model or a ridge reads the stable columns and prefers them.
`fit: {align: none}` keeps the unaligned pair. The chain runs **forward in time only** — a fit aligned to a later one would carry a trace
of rows it may not read — and skips the change points that have no fit (`minRows`, an empty window). `minBlocks`
does not stop it: it decides which rows *read* a fit, not which change points are fitted, so the chain starts at the
first change point that has a fit even when no row reads that one (a reproduction orients the first fit by the
static rule and aligns every later one to its predecessor, read or not). The whole-input
model, which a static serving run loads in place of the forward fits a training run read, is aligned last, to the end
of the chain, so serving continues the columns the consumer's model was trained on. An artifact that already exists
is kept, as always: one this chain wrote in an earlier run is a point of the same chain (the fits of the earlier
blocks do not depend on what follows them), but one written **before `fit.align` existed** holds the old orientation
— the run warns about exactly that case, and `fit.artifact.refit: true`, once, rewrites it.

An alignment can anchor only as many columns as the two fits have in common. A component the previous fit did
not have (a vocabulary that was still smaller than `rank`) takes the direction left over, oriented by the static
rule — a fit growing. When two fits **share less than they have columns** — consecutive windows of an embedding
with a value or two in common, the usual cause being a `fit.window` of few, small blocks over a field with many rare
values — the shared part anchors what it can and the other columns are that fit's own leading components: as
determinate as a static fit, but they continue nothing. The run counts the change points where that happened and
warns (`… shared too little with the fit before them to anchor every column`); a longer `fit.window`, larger
blocks or a smaller `rank` give consecutive fits more in common. Part of the plan hash when declared; a static fit ignores it (`<type>.fit.align` warning), as do the fits
without such a freedom (curves, quantile knots, level statistics).

**Residuals (`outputs: [scores, residual, residualNorm]`).** The scores say where a vector sits on the leading
`rank` components; the residual is what those components do not explain — `x − mean − scale · Σ score_k ·
component_k`, per input and **in the units of the input** (the idiosyncratic part of each series once the common
factors are taken out). `residual` emits one column per input, `<name>_resid_<input>`, and needs named `inputs`
(an array has no named dimensions: `svd.outputs`); `residualNorm` emits `<name>_residnorm`, the Euclidean length
of the residual vector, and works for an array input too. With every component kept (`rank` = the vector length)
the residual is 0. The columns share the block's fit (static or forward) and read null wherever the scores do.

### Smooth curve over a numeric key (population, type: smooth)

```yaml
  - name: price_curve
    scope: population
    type: smooth
    input: start_price                 # the numeric key x
    target: sold                       # the numeric / boolean target y (an input field or a column)
    range: [0, 500]                    # [lo, hi] of the key — required (see "Knots"); keys beyond it are clamped to it
    segments: 10                       # equal intervals of the range (default 10)
    degree: 3                          # B-spline degree 0..5 (default 3 = cubic; 0 = smoothed steps)
    penalty: {order: 2, lambda: reml}  # difference penalty: order 1 | 2 | 3 (default 2), lambda reml (default) | a positive number
    outputs: [curve]                   # curve (default) -> price_curve | residual -> price_curve_resid
    fit: {mode: forward, blocks: {size: P90D}}   # static (default), forward, or inherited from a top-level forward fit
```

An encoding keyed on bins of a numeric field loses what happens inside a bin and at its edges; `smooth` fits the
conditional mean of the target as a **curve** of the key instead: `f(x) = Σ_j β_j B_j(x)` over `segments + degree`
uniform B-splines, with a penalty `λ‖Δ^order β‖²` on the differences of neighbouring coefficients (a P-spline). The
penalty, not the knot count, sets the smoothness — leave `segments` generous. `order` names what the curve
shrinks towards as `λ` grows: a constant (1), a straight line (2, the default), a parabola (3).

- **The strength `λ`.** `lambda: reml` (default) chooses it by restricted maximum likelihood through the mixed-model
  reading of the penalty — the smooth counterpart of `weights: varianceComponents` for key lattices: a noisy target
  is shrunk to the line, a clear non-linear signal keeps its shape. A declared number fixes it (`λ = σ²/τ²`, so the
  same number smooths a small sample more than a large one). The chosen value, the effective degrees of freedom
  (`edf`: `order` = fully shrunk, `segments + degree` = unpenalised) and the residual variance are in the artifact
  and the run log. When the data shows no curvature (or the key takes a few values only) the criterion flattens
  into a plateau towards `λ → ∞` and has no minimum to locate: a best strength REML cannot tell from an end of its
  search (16 decades around `tr(XᵀX) / tr(P)`) is reported **as that end**, marked `limit: polynomial` (or
  `unpenalised` at the other end) in the artifact and the log — the curve is the penalty's polynomial either way,
  and the strength is a fixed number rather than wherever on the plateau rounding puts a minimiser. When you
  reproduce a curve elsewhere, compare curves, not strengths: away from the limits REML locates `log10 λ` to about
  1e-4, which moves the curve by about 1e-6.
- **Execution.** A row contributes the vector `[B(x), y]` to the same (n, Σz, Σzzᵀ) accumulator an `svd` block uses,
  which holds `XᵀX`, `Xᵀy` and `yᵀy` — everything the solve *and* the REML criterion need. No row leaves the
  workers, the block shares the fit stage's one Combine with the svd blocks, and the small penalised system
  (tens of coefficients) is solved on one worker. The target is centred before the solve, so a large level costs
  no precision.
- **Knots.** They are laid over `range` before the single pass over the rows, which is why the range is declared
  and not read off the data; a key outside it is clamped (the curve is constant beyond its ends), in the fit and in
  the apply alike. For knots **at the data's quantiles**, feed a uniform `quantileTransform` column: its range is
  `[0, 1]` and `range` may then be omitted (`smooth.range` info) — the transform gets a fit stage of its own ahead
  of the curve's.
- **Missing values.** A row without a key or a target takes no part in the fit; a row without a key reads null. A
  fit with no more rows than `penalty.order` has no curve and reads null everywhere.
- **The curve is a feature, the residual is a target.** `price_curve` reads the *other* rows' targets through the
  fit and only the row's own key, so it is as available as the key (lineage `derivedFrom: outcome` for an outcome
  target). `outputs: [residual]` adds `<name>_resid` = target − curve, which reads the row's **own** target and is
  as available as that target: consumed by another block — typically `targets: [{field: price_curve_resid, ...}]`
  of an encoding, which then estimates an entity's effect *net of* the key's curve — it is kept as an intermediate
  (`availability.intermediate`); declared as `output.roles.label` it is a label; otherwise it is an
  `availability.violation`.
- **Fit modes.** Under `static` every training row's own target shapes the curve it reads (the static-fit caveat
  of any target-consuming fit: harmless for serving from an artifact, optimistic inside the training set; read from
  a history, it reaches the past rows too — see *The residual in a history*). Under
  `forward` the moments are kept per time block and the curve is re-solved for every block window a row may read —
  the complete blocks within `fit.window` whose **targets are known at predictAt** (the target's settlement and
  ingestion lag delays the readable blocks, as for a forward encoding), the row's own block excluded; `minBlocks` /
  `minHistory` / `minRows` as for svd (a curve's default `minRows` is one more than its coefficients — see *Forward
  block fits*), and `λ` is re-chosen per window under `reml`. **Without `fit.window` the curve is fitted on the
  whole history**: once years of blocks have accumulated one more block hardly moves it, so it is close to a fixed
  non-linear transform of the key. To follow a relation that drifts, declare a rolling `fit.window` (`P730D`,
  say). `fold` / `expanding` are rejected
  (`smooth.fit.mode`). The artifact `<planHash>/<block>.smooth.json` holds the whole-input curve (range, segments,
  degree, penalty order, λ, edf, σ², n, coefficients) for a static serving run.
- Several keys are several blocks; chain them through the residual (`target: <previous>_resid`) for an additive
  fit by hand — each link is a fit stage of its own, and a row `expr` summing the curves (`by_price + by_quantity`)
  is the additive prediction, evaluated in the last of those stages. `method: isotonic` / `rff`, several inputs in
  one block (additive / tensor smooths) and category-varying curves are not implemented (`smooth.method`).
- **A curve per category, by hand.** A row without a key takes no part in the fit and reads null, so a key masked
  to one category fits that category's curve, and a row `expr` picks the row's own (both curves share a fit stage):

  ```yaml
  - {name: price_bulk,   scope: row, expr: "quantity > 1 ? start_price : null"}
  - {name: price_single, scope: row, expr: "quantity > 1 ? null : start_price"}
  - {name: curve_bulk,   scope: population, type: smooth, input: price_bulk,   target: sold, range: [0, 500]}
  - {name: curve_single, scope: population, type: smooth, input: price_single, target: sold, range: [0, 500]}
  - {name: price_curve_by_kind, scope: row, expr: "quantity > 1 ? curve_bulk : curve_single"}
  ```
- **The residual alone.** `outputs: [residual]` emits no curve column. It is the form to use when the *key* is
  known only after the event (a closing price): its curve would be an `availability.violation` as an output, while
  the residual — the target net of that key's curve — is consumed as an encoding target like any other.
- **The residual in a history.** A sequence block reads the residual like any other outcome: a lag, a window mean or
  an ewma of past rows' surprises.

  ```yaml
  - name: price_curve
    scope: population
    type: smooth
    input: start_price
    target: final_price
    range: [0, 500]
    outputs: [residual]
    fit: {mode: forward, blocks: {size: P7D}}
  - name: surprise
    scope: sequence
    entity: seller
    windows: [{maxEvents: 5}]
    ops:
      - {type: lag, fields: [price_curve_resid], k: 1}
      - {type: aggregate, field: price_curve_resid, funcs: [mean]}
  ```

  What a past row contributes is the residual **it computed at its own time**: under `forward`, its target minus the
  curve fitted on the blocks readable at that row. The value is frozen once computed — a later row does not
  re-read the past row under its own, newer curve. A row with no curve behind it (fewer than `minBlocks` blocks or
  `minRows` rows readable at its time) has a null residual: a `lag` reads that null (the previous event exists, its
  value is missing), while `aggregate` / `ewma` skip it. The sequence columns are `windowShift` by the target's own
  availability (settlement + ingestion lag): the residual of a past row enters the window once its target is
  known. Under `static` the same columns read past residuals of the **whole input's** curve, which holds the targets
  of the rows after them — the reading row's own included —, so the window shift does not keep them out within the
  training input; the plan warns (`fit.mode.static.past`, also when the history reads the residual through a row
  column, or an expanding encoding takes it as a target). Fit the curve `forward` for a history that holds in
  training; a static curve stays right for serving from an artifact fitted on an earlier period.

### Copula (population, type: copula)

```yaml
  - name: price_rel
    scope: population
    type: copula
    inputs: [start_price, quantity, current_bid_t10]   # 2 to 31 numeric fields / columns
    family: gaussian                   # gaussian (default) | t — with df: <degrees of freedom>, see "Family t" below
    marginals: {bins: 100, clip: 0.001} # quantile transforms expanded per input (the defaults); or: marginals: scores
    shrink: oas                        # oas (default) | none | a number in [0, 1): R <- (1 - λ) R + λ I
    eigenFloor: 1.0e-6                 # the smallest eigenvalue R keeps (default 1e-6)
    diagnose: {tail: 0.95, pairs: all} # optional: does the Gaussian copula see the joint extremes and the ties? (below)
    outputs:                           # default: [conditional] = every input given the others
      - conditional                    # price_rel_cond_<input> for every input
      - {conditional: start_price, given: [quantity]}         # price_rel_cond_start_price_given_quantity
      - {conditionalProb: current_bid_t10, as: bid_given_rest} # Φ of the conditional position
      - {expected: current_bid_t10, given: [start_price, quantity]} # price_rel_expected_current_bid_t10_given_start_price_quantity
      - jointRank                      # price_rel_jointrank
      - logDensity                     # price_rel_logdensity
      # - {jointRank: true, as: atypical} # a joint readout under a name of its own
    fit: {mode: forward, blocks: {bucket: month}, window: P2Y, artifact: {uri: "gs://bucket/features"}}  # static | forward
```

A copula separates a multivariate distribution into its **marginals** (each input on its own) and its **dependence**
(how the inputs move together). The block takes the marginals as quantile transforms — every input becomes its normal
score `z = Φ⁻¹(F(x))` — and fits the dependence of those scores as one correlation matrix `R`, read as the Gaussian
copula (default) or, with `family: t` and a declared `df`, as the t copula (the same `R`, heavier joint tails — see
*Family t*). What a row reads is then a property of the *relation* between its inputs, not of their scales: any monotone
transform of an input (a log, a price in another currency, a rank) leaves every output the same (exactly when the
marginal has a knot per distinct value, up to the interpolation between knots otherwise), heavy tails and outliers
are ranks, and under `forward` every output stays calibrated as the inputs drift.

| output | column | value |
|---|---|---|
| `conditional` (bare) | `<name>_cond_<input>` per input | the input's position given **all** the other inputs |
| `{conditional: x, given: [a, b]}` | `<name>_cond_x_given_a_b` | `(z_x − r_xS R_SS⁻¹ z_S) / sqrt(1 − r_xS R_SS⁻¹ r_Sx)` over S = the `given` inputs — standard normal under the model: 0 = where the others put it, +2 = two standard deviations higher than they imply. Under `family: t` the conditional of the t coordinates is a t with `df + |S|` degrees of freedom around the same regression, scaled by `sqrt((df + y_Sᵀ R_SS⁻¹ y_S) / (df + |S|))` (far-out conditioning inputs widen it); the column is the normal score of that t position, so it is standard normal under either family and reads the same way |
| `conditionalProb` (bare or `{conditionalProb: x, given}`) | `<name>_condprob_…` | `Φ` of the conditional position (under t its t CDF): the conditional copula `C(u_x \| u_S)` in (0, 1). For a tree model prefer `conditional` — a probability squeezes the tails near 0 and 1 |
| `expected` (bare or `{expected: x, given}`) | `<name>_expected_…` | the conditional median of x's normal score given S, in the score's units — under the Gaussian the conditional mean too: `m_x + s_x r_xS R_SS⁻¹ z_S` (`m_x`, `s_x` = the score's fitted mean and standard deviation, ≈ 0 and 1), the Gaussian copula regression of x on S, "where the others put it"; under t the regression's position in t coordinates mapped back to a normal score. It does not read x, so it is defined when x is missing (null when none of `given` is observed) — and an outcome's expected score given pre-event inputs is a feature (below). In score units, not x's own: for a tree model the conditional median of x in its own units is a monotone function of it (and so is any other conditional quantile among rows that observe the same `given` inputs), so it carries the same information |
| `jointRank` | `<name>_jointrank` | the χ²(k) CDF of `zᵀ R⁻¹ z` over the k inputs — under t the F(k, df) CDF of `yᵀ R⁻¹ y / k`: how atypical the combination is as a whole, on a probability scale (0.99 = more unusual than 99% of the vectors the model expects). The lower tail is computed directly, so a row near the centre reads a small probability with its digits, not 0 |
| `logDensity` | `<name>_logdensity` | `log c(u) = −½ log det R − ½ zᵀ (R⁻¹ − I) z` (under t the multivariate t density of `y` over the product of its t marginals): what the dependence alone makes of the combination — positive when it is more common than independent inputs would make it, negative when the inputs disagree with how they usually move together. Unlike `jointRank` it ignores how extreme each input is on its own |

`as:` names a readout's column (its full name, without the prefix) — on a conditional entry, or on a joint readout
written `{jointRank: true, as: <name>}` / `{logDensity: true, as: <name>}`; two readouts with one name are an error
(`copula.outputs`). `given` lists other inputs, each once (`copula.given`); omit it to condition on every other
input.

- **Marginals.** By default every input gets a `quantileTransform` block of its own, named `<name>_z_<input>`
  (normal scores, `bins` intervals, probability clamp `clip` — default `0.001`, so an extreme row reads at most
  ±3.09 rather than ±4.75; intermediate, not emitted; their artifacts sit next to the copula's). They take the
  copula block's `fit` (mode, blocks, window, minBlocks, artifact): one fit stage for the marginals, one after it for
  the copula. `marginals: scores` takes the inputs as normal scores already — quantileTransform columns with
  `distribution: normal` declared by you, so their settings are shared with other uses (a `copula.marginals`
  warning names an input that is not one; the copula standardises its scores but cannot fix their shape).
- **Fit.** The correlation is solved from the moments of the score vectors (n, Σz, Σzzᵀ) — the state an svd keeps,
  one Combine per time block, nothing gathered on one worker. The scores are standardised with their fitted mean and
  standard deviation (≈ 0 and 1 for in-sample marginals), and `R` is shrunk towards the identity: with
  `shrink: oas` (default) by the Oracle Approximating Shrinkage intensity, computed from `R` and the number of
  rows alone (Chen, Wiesel, Eldar and Hero 2010; derived for Gaussian data, which normal scores are) — strong with
  few rows or unrelated inputs, negligible with many rows and real dependence; a number fixes λ, `none` switches it
  off. Eigenvalues below `eigenFloor` are then raised to it, so `R⁻¹` exists and every readout stays finite even with
  two near-identical inputs. The artifact `<planHash>/<block>.copula.json` holds the family (and `df`), the dimension, n,
  the means and standard deviations, the shrinkage method and value, the number of floored eigenvalues and `R`.
- **Family t** (`family: t`, `df: <number>` required, > 0). The same `R`, read as a t copula: every standardised score
  becomes the t quantile at its probability, `y = T_df⁻¹(Φ(z))`, and the vector `y` is multivariate t with correlation
  `R` and `df` degrees of freedom. A t copula has **tail dependence** — joint extremes are more frequent than the
  correlation alone would make them, in every corner (two inputs crash together, and a crash in one with a spike in the
  other, more often than a Gaussian with the same `R`) — and the smaller `df`, the heavier the joint tails; above a
  few hundred it is the Gaussian. `df` is **declared, not fitted**: the fit solves moments, and a likelihood over the
  rows would need a pass of its own. Take it from a Gaussian block's `diagnose` report (`dfSuggested`, below) or choose
  it by validation; `df: 4` is a common starting point. `R` stays the normal scores'
  correlation (under a true t copula a close estimate, slightly below the t copula's own at small `df`). What changes
  per readout is in the table: `conditional` and `expected` remain normal-score columns (comparable across families,
  feedable to the same model), `conditionalProb` / `jointRank` / `logDensity` are the t copula's probabilities and
  density. Cost: one t quantile per input and row (the inverse incomplete beta), a few microseconds; the fit is the
  same Combine. `shrink` / `eigenFloor` / `marginals` / `fit` apply unchanged (`fit.align` is ignored as for the
  Gaussian); `df` is in the plan hash, so a serving config must declare the same one (an artifact loaded under a pinned
  `fit.artifact.id` is read with the config's `family` / `df`: they change the readouts, not the fit). `df` on a Gaussian block is a
  warning (`copula.df`), a missing or non-positive `df` with `family: t` an error, any other family `copula.family`.
- **Rows that enter the fit.** Only complete score vectors: a row with a missing input (null / NaN) takes no part
  (as in svd). `fit.minRows` defaults to the number of inputs + 1; an input without spread (a single value, one mass
  point) leaves nothing fitted and every readout null (the run log says which input).
- **Missing inputs at read time** are marginalised out: the Gaussian copula of the observed inputs is the one with
  the sub-matrix of `R`, so a `conditional` conditions on the observed part of `given`, and `jointRank` /
  `logDensity` run over the observed inputs (k = how many there are). A `conditional` whose own input is missing
  reads null; with none of `given` observed it reads the input's own standardised score, while `expected` reads null
  (a mean score would carry nothing about the row and read like one the others put exactly at the average). The solved systems depend
  only on which inputs a row has and are cached per pattern, so a row costs a few dot products.
- **Availability.** A readout reads on the row only the scores it is computed from (the input and its `given` for
  `conditional`, the `given` alone for `expected`, every input for `jointRank` / `logDensity`), and the fit reads every
  score of the past rows. An
  outcome among the inputs therefore shapes the fit — a static fit says so (`fit.mode.static` info, the static-fit
  caveat: each training row's own outcome is one of the rows behind `R`; with d² parameters this is far milder than
  a per-key encoding, but only `forward` is leak-free) and a forward fit's readable blocks are delayed by the
  outcome's settlement and ingestion lag — while a readout that does not read it on the row is a feature:
  `{expected: final_price, given: [start_price, quantity]}` is the outcome's expected score from what is known
  before the event (a Gaussian copula regression of the outcome, a baseline for a model). A readout
  that does read it (`{conditional: final_price}`) is an outcome itself: an `availability.violation` as a feature,
  or a margin-free normalised label when declared as `output.roles.label` (how far above what its attributes imply
  the item sold).
- **Forward.** Under `fit.mode: forward` the marginals and the copula walk forward together: a row reads the
  correlation solved over the complete blocks before it (within `fit.window`) whose inputs are known at predictAt.
  The moments of a block are those of the scores its rows read — each scored with the marginals of *its* readable
  window — so the copula is the dependence of the walk-forward scores a model downstream actually sees. A row whose
  marginal scores are still null (the marginals' own `minBlocks` / `minHistory`, or a window without values) takes
  no part in any copula fit, so **the marginals' warm-up is the copula's too**; a copula-level `minBlocks` /
  `minRows` lengthens it. `fit.window` forgets old blocks; there is no exponential down-weighting. Unlike svd the
  readouts have no basis to align across re-fits (`fit.align` is ignored, `copula.fit.align` warning). The artifact
  holds the whole-input correlation for a static serving run; it is solved from the forward scores, which match the
  whole-input marginals' scores when the inputs do not drift.
- **What a Gaussian copula cannot see.** It has no tail dependence: two inputs that crash together more often than
  their overall correlation implies look like any other pair with that correlation (`family: t` sees that, with one
  `df` for every pair; a dependence that is asymmetric between the upper and the lower tail is beyond both families).
  `conditional` is linear in the scores (a rank-space regression), so a relation that is not monotone is invisible to it.
- **`diagnose`** (`true`, or `{tail, pairs}`; off by default) reports, from the whole-input fit, whether that matters for
  your inputs. For every pair (or the `pairs: [[a, b], ...]` listed), it counts the rows beyond the `tail` quantile
  (default `0.95`) of one input that are beyond it in the other too — and the mirror below `1 − tail` — and holds the
  share against what a Gaussian copula implies **at that threshold** (not 0: with ρ = 0.5 at 0.95 it is about 0.24),
  with its binomial standard error. Only the dependence is compared: the implied share uses the scores' sample
  correlation (not the shrunk one the readouts use — shrinkage alone would look like missing tail dependence) and is
  taken at the exceedance rates actually observed (an input whose top 8% is one tied value is held against a
  copula with 8% beyond, not 5%). A share more than two standard errors above it (and at least five
  joint rows) is logged as a warning: joint extremes are more frequent than the model's dependence allows — a tail
  feature, or a t copula, would see them. For every pair tail whose share exceeds the Gaussian's, `dfMatch` is the
  degrees of freedom of the t copula that would imply exactly that share (at the same exceedance rates and
  correlation; a bivariate t orthant integrated numerically), and once some tail is flagged the report ends with
  `dfSuggested`, their median over the pair tails — the `df` to declare with `family: t` (one `df` serves every pair,
  so a spread of `dfMatch` values is itself a finding: the pairs differ in tail behaviour). A block that is already
  `family: t` is held against the t copula's implied share at its declared `df`, reports each pair's tail-dependence
  coefficient `tailDependence` = `2 T_{df+1}(−sqrt((df+1)(1−ρ)/(1+ρ)))`, flags the tails the declared `df` still
  under-states (a smaller `df`) and notes those it over-states (a larger one). For the inputs whose marginals the block expands it also counts **point
  masses** — values sitting on a run of tied knots, a mass of at least `1 / bins` of the rows (a zero-inflated count's
  zeros) — and, per pair, how often both inputs are on one, against the product of their shares: masses that occur
  together put a spike into the scores the correlation is fitted on and narrow the conditional spread around it
  (warned when both are on a mass in at least 1% of the rows and more than twice as often as independence).
  Inputs taken with `marginals: scores` have no mass flags. The report is in the run log (every finding as a warning,
  the other pairs as info while there are at most 50 lines) and in the artifact under `diagnostics` (per pair `rho`
  (sample) and `rhoModel` (as fitted), and per tail `rows` beyond, `together`, `observed`, `implied`, `excess`, `se`;
  `mass.shares` / `mass.pairs`). The readouts do not change — the indicators ride behind the scores in the same
  moments, which grow to `(4d)²` numbers per time block. Only the whole-input fit is reported, also under `forward`,
  and only by the run that fits it: a run that loads the artifact does not repeat the report — read `diagnostics`
  from `<block>.copula.json`.
- **`diagnose` and serving.** `diagnose` is part of the spec, so it is in the plan hash like every other key: a serving
  config that drops it looks in another artifact directory — a streaming run fails with *requires an existing
  artifact*, a batch run fits again on its own input. Keep `diagnose` in the serving config — a run that loads the artifact does no fit, so it costs
  nothing there — or pin the version with `fit.artifact.id` (an artifact written with `diagnose` reads the same
  without it).
- **Cost.** The state is d² numbers per time block; the fit inverts at most a d × d matrix per change point; a row is
  a few dot products per readout. `fold` / `expanding` are rejected (`copula.fit.mode`).

Diagnostics: `copula.inputs` (fewer than two, more than 31, repeated or non-numeric inputs), `copula.family`,
`copula.shrink`, `copula.eigenFloor`, `copula.marginals` (bins / clip out of range: error; scores that are not
normal-score columns: warning; the expanded marginal blocks: info), `copula.outputs`, `copula.given`,
`copula.parameters` (an unknown key in `marginals`, a top-level `bins` / `clip` / `distribution`, or an output in another shape), `copula.diagnose` (a `tail` outside (0.5, 1) or at / beyond `1 − marginals.clip` (the expanded scores are capped there), a pair that is not two different inputs,
an empty `pairs`: error; what the report covers: info), `copula.fit.mode`, `copula.fit.align`.

### Sequences of values (population, types: transitionStats, spectralEmbedding)

Two population types read the **values an entity takes one after another** — a seller's grades, a machine's states,
a customer's plan changes: `sequenceOf: {entity, field}` names the entity (`entities[].name`) and a categorical field
— a string, a boolean or an integer code, which includes the INT64 column of a `type: bin` row block or of a
`discretize` block (a continuous numeric field must be binned first). Both are built on the entity's previous values, an ordinary `lag` that the block
expands under its own name as intermediate columns (`<name>_all_prev_lag<i>`, most recent first), so they need no
keyed pass of their own and schedule like the blocks they stand for.

```yaml
  - name: grade_next
    scope: population
    type: transitionStats
    sequenceOf: {entity: seller, field: condition_grade}
    order: 1                                   # previous values that make the state (1..4, default 1)
    emit: [{toValueProb: good}, distribution]  # grade_next_to_good (FLOAT64) and the map grade_next_to
                                               # also: ownValueProb | surprisal | entropy | expected (one FLOAT64 each)
    blend: {perEntity: true, priorWeight: 20}  # optional: the entity's own transitions, shrunk toward everyone's
```

**transitionStats** is "what comes next, given where the entity is": the distribution of the field's value
conditional on the previous `order` value(s). It is a desugaring, not an estimator of its own
(`transitionStats.expansion` info spells it out): an **expanding** `encoding` with `stats: [distribution]` keyed on the
state and shrunk along the chain `(entity, state) → (state) → shorter states → marginal` — the Dirichlet-Multinomial
case of *Shrinkage*, `p(level) = (counts + λ · p(parent)) / (n + λ)` with `λ = blend.priorWeight` (default 20) — so it
is strictly past, leak-checked and windowless like any expanding encoding, and a row reads exactly what the explicit
`lag` + `encoding` blocks would read. Without `blend` (or with `perEntity: false`) the transitions are pooled over
entities: `(state) → … → marginal`. The chain backs off the way every chain lattice does (*Shrinkage* below):
a row reads from the **deepest level of its chain that has rows** — its effective leaf — and leave-node-out
(always on here) takes *that* level's rows out of the coarser levels before they are blended in. With
`blend.perEntity`, an entity's first transition out of a state has an empty `(entity, state)` level, so it reads the
pooled `(state)` level, shrunk toward its coarser levels net of that state's rows; a state never seen before reads the
deepest coarser level that has rows — a shorter state when `order` > 1, the marginal at the end; an entity's first
event has no previous value, so its state levels are empty and it reads the marginal. Recompute it with the declared
leaf and the backed-off rows come out a few percent off — the effective leaf is the reference.
`{toValueProb: v}` emits the probability of one next value (0 when the value is absent from the map, null when nothing
is known yet) — `v` is written as the field holds it, a number for an integer code
(`{toValueProb: 0}` → `<name>_to_0`); `distribution` emits the whole map. Four **readouts** of the distribution
take one column each, `<name>_<readout>`: `ownValueProb` is the probability the state gave to *the row's own
value* — how usual this step was for the entity, without listing every value — and `surprisal` its `−ln`;
`entropy` is `−Σ p ln p` of the map (how undecided the state is); `expected`
is `Σ v · p`, the probability-weighted mean of an integer code (an ordered band, a bin index: the field must be an
integer type — a string field, even one holding digits, is a `transitionStats.emit` error). `ownValueProb` and `surprisal` read the row's own value, so they are as
available as the field: on an **outcome** field they are availability violations — usable as an intermediate
target or a label, not as a feature (`transitionStats.emit.own` hint) — while `entropy`, `expected` and
`toValueProb` read the distribution only. **What the map holds.** Its categories are the values counted at any
level of the row's chain before the row (strictly past, leave-node-out applied) — it is built per row, not from the
whole input, and it never holds a zero entry (the blend weight is strictly between 0 and 1). The marginal counts
every earlier row's value, an entity's first event included, so the map holds every value the field took before the
row. So `ownValueProb` is **0 when the row's own value is absent** from the map — the value's first appearance in the
field (no row of any entity held it before) — and `surprisal` is then null (no `−ln 0`); both are null when the row's
own value is null, and they, like the other readouts, are **null when nothing is known yet** (the map is empty: no
earlier row held a value of the field at all — an entity's first event after other rows reads the marginal, not
null). It is
always expanding, whatever the top-level `fit.mode` (a value distribution has no static form). When the field is an
outcome the usual window shift applies to the lag and to the counted transitions alike.

```yaml
  - name: grade_embed
    scope: population
    type: spectralEmbedding
    sequenceOf: {entity: seller, field: condition_grade}
    cooccur: {window: 2, weighting: ppmi}      # steps back that count as co-occurring (1..8, default 2); ppmi only
    rank: 8                                    # coordinates grade_embed_0 .. grade_embed_7 (default 8)
    of: current                                # embed the row's own value (default) | previous: the value it comes from | [current, previous]: both, from the one fit
    maxValues: 256                             # vocabulary cap, by co-occurrence mass (2..1024, default 256)
    fit: {artifact: {uri: "gs://bucket/features"}}   # static (default), forward, or inherited from a top-level forward fit
```

**spectralEmbedding** gives a categorical state numeric coordinates from the company it keeps: every (value, a value
at most `window` steps earlier in the same entity's sequence) is one co-occurrence, the counts become a positive
pointwise mutual information matrix `max(0, ln(C_ab · T / (r_a · r_b)))`, and its eigenvectors of largest
|eigenvalue|, scaled by `sqrt(|eigenvalue|)`, are the coordinates (the symmetric factorisation; oriented so the
largest loading is positive — a re-fit reproduces the columns; under `fit.mode: forward` every fit is rotated into
the coordinates of the one before it instead, see *Alignment of forward fits*). Values that follow and precede the same values land
close together, which lets a model generalise across a high-cardinality state without a target: no label is read, so
the columns are as available as the embedded value. `of: [current, previous]` reads the one fit twice — the row's
value as `<name>_<k>`, the value it comes from as `<name>_prev_<k>` — which is how to get both: two blocks that
differ only in `of` count the same pairs and solve the same eigenproblem twice (and, under `forward`, are aligned
as two separate chains). `of: previous` embeds the state the entity comes from — the form
to use when the field itself is an outcome (the row's own value would be an `availability.violation`). A value that
is missing, unseen in the fit or beyond `maxValues` reads null, as do the surplus columns when there are fewer
values than `rank`. A value the cap keeps but whose every co-occurrence partner it dropped reads null too: with no
co-occurrence row it has no position, rather than the origin of the fitted space. The fit state is the pair counts — a sum of row contributions, so one Combine (per time block
under `fit.mode: forward`, where a row reads the complete blocks before it and the usual `window` / `minBlocks` apply)
— and the eigenproblem is solved on one worker: up to 128 values by the same Jacobi sweep every earlier fit used,
beyond that by a tridiagonal decomposition (Householder, then QR) that takes 0.15 s for 700 values and 0.5 s for
1024 where the sweep took 7–15 s — so a forward fit's solve, once per change point, stops being the stage that sets
the run time. The matrix itself is dense in the distinct values, hence the cap. The cap is
applied before the pairs are counted (one extra pass over the fit input ranks the values by co-occurrence mass), so
the Combine state is bounded by `maxValues` rather than by the field's cardinality; under `fit.mode: forward` those
values are chosen over the whole input while the counts stay per block — when the field has more values than
`maxValues`, *which* values are embedded therefore depends on the whole input, the one thing in a forward embedding
that is not walk-forward (the `fit.mode.forward` info states it). Artifact
`<planHash>/<block>.spectral.json` (values with their coordinates, eigenvalues, pair count). A PPMI matrix is not
definite: some of the components of largest |eigenvalue| may have a **negative** eigenvalue, and the artifact's
`eigenvalues` (one per coordinate, in column order) carry the sign. Distances between coordinates are meaningful
for every component; a dot product reproduces the PPMI only over the components of positive eigenvalue.

### Shrinkage and key lattices (population)

```yaml
  - name: enc
    scope: population
    type: encoding
    keySets:
      - keys: [seller_id]                         # flat: seller → global
      - keys: [seller_id]
        structure: hierarchy                      # seller → parent (from a field of the row) → global
        parentRef: seller_group
      - keys: [seller_id]
        hierarchy: [[category], []]               # explicit lattice: seller → category → global
      - keys: [category]                          # main effect, required by the cross below
      - keys: [condition_grade]
      - keys: [category, condition_grade]
        structure: cross                          # cell → additive(main effects) → global (sequential estimator)
        shrinkage: {priorWeight: 50}              # keySet-level override
      - keys: [grade_all_condition_grade_lag1, grade_all_condition_grade_lag2]
        structure: sequence                       # a path, most recent first: (lag1, lag2) → (lag1) → global
        as: gradePath                             # the {keys} segment of the emitted names (default: the keys joined by _)
      # - keys: [session_id, seller_id]
      #   structure: additive                     # the main effects alone, no cell level (estimator: joint only; see Fixed levels)
    targets:
      - {field: sold, stats: [mean]}
    shrinkage:
      estimator: sequential                       # backoff (chains, default) | sequential (additive / cross, default) | joint (fit.mode static / fold / forward only)
      weights: varianceComponents                 # fixed: w = n / (n + priorWeight); varianceComponents: λ = σ²/τ² per level (method of moments; see the limits for the rows it is estimated from)
      priorWeight: 20                             # fixed pseudo-count, and the fallback when a level has too few keys
      family: gaussian                            # gaussian | betaBinomial | gammaPoisson | dirichletMultinomial; default derived from the stat
      scale: logit                                # identity | logit | log; required when a lattice uses additive
      leaveNodeOut: true                          # subtract the leaf's own statistics from every ancestor (in a chain, the leaf = the deepest level that has rows)
      output: [composed, deviations, effectiveN]  # composed (default) | deviations (dev0, dev1, ...) | effectiveN (<stat>__neff) | variance (<stat>__var, joint + fixedLevels)
      # fixedLevels: [session_id]                 # joint: a level fitted as fixed effects, not shrunk (see Fixed levels)
```

`smoothing: {type: bayesian, priorWeight: N}` is accepted as the legacy spelling of fixed-weight
shrinkage toward the global mean. Every lattice level is evaluated as its own keyed stage over the same
window and target, and the composition is a per-row formula: `est(level) = est(parent) + w · (t(mean) −
est(parent))` from the global level down to the key, on the declared scale. `share` is
`n_key / n_global` over strictly-past rows. With `leaveNodeOut` (the default) the rows of the leaf are taken out of every
ancestor before it is shrunk toward them (an ancestor contains them, so it would otherwise pull the leaf toward
itself) — in every fit mode alike: the expanding replay subtracts the key's past rows from every ancestor's past, a
`static` / `fold` / `forward` lookup the key's statistics from the ancestors' (the whole-input, out-of-fold or forward
ones), so on the identity scale a reproduction reads the root as `(Σ_root − Σ_key) / (n_root − n_key)` — on logit / log
that same mean mapped by the scale, and under an `offset` on logit / log the score term `(S_root − S_key) / (V_root −
V_key)`. In a chain lattice the leaf is the **deepest level that has rows**: a row whose declared leaf is
empty — a key never seen, a null key component, or under `fit.mode: forward` a key with fewer than `minBlocks`
readable blocks of its own (its level reads null) — backs off to a coarser level, and it is that level's rows
that leave the ancestors (a forward key below `minBlocks` stays inside the ancestors it reads), so the row reads
exactly what the lattice declared from that level reads. A lattice
with `additive` (`structure: cross`) keeps the declared cell instead: the main-effect chains take out the cell
they generalise, and an empty cell has nothing to take out.

**Paths (`structure: sequence`).** The keys are the steps of a path **declared most recent first** —
typically the `lag` columns of a categorical field (`- {type: lag, field: condition_grade, k: 2}` →
`..._lag1`, `..._lag2`), optionally led by a field of the current row — and the lattice is the chain of the
path's suffixes: `(k1, k2, k3) → (k1, k2) → (k1) → global`, i.e. the explicit `hierarchy: [[k1, k2], [k1],
[]]`. The statistic of a long path is shrunk toward what the shorter, better-observed path says, and a row
whose older steps are null (an entity with a short history) or whose path was never seen reads its **longest
known suffix** — the value a path declared with only those steps reads, leave-node-out included — so young
entities are not dropped the way a cross of lag columns drops them. At least two
keys (`encoding.keySet.sequence`); the info of the same code lists the derived levels, and the same code
warns when the block declares no `shrinkage` at all — the chain is only composed for a shrunk statistic, so
without it the column is the raw full-path value and an unseen path reads null. A chain composes top-down
(`backoff`) whatever `estimator` the block declares (`sequential` is the estimator of an `additive` / `cross`
lattice). Every level is a keyed stage of its own, so a path of `k` steps costs `k` shuffles; keys that
derive from an outcome (the lags of `sold`) need `fit.groupBy` under `fit.mode: fold`, like any such key.

**Estimators.** `backoff` is the top-down pass above, one level at a time; `sequential` (the default of a
lattice with `additive` / `cross`) shrinks a cell toward the sum of the shrunk main effects, so it absorbs
part of an interaction into whichever main effect comes first when the keys are confounded. `joint` fits
every level of the lattice **simultaneously** as one ridge / BLUP system over the lattice's cells (the
indicator basis of every level's contexts, `t(y) = μ + Σ e_level + ε`): confounded contexts are separated
without an order-dependent bias, and `deviations` are the orthogonalised per-level effects (`dev0` = the
leaf, then each coarser level, on the transform scale) while `effectiveN` is the leaf's `n + λ`. The solve
needs the whole cell table, so `joint` requires `fit.mode: static | fold | forward` (one solve; one per fold
on the other folds' cells; under `forward` one per block window — a row reads the solution over exactly the
blocks `(usable − windowBlocks, usable]`, like the per-level statistics, and gets null when nothing lies in
its window) and is rejected under `expanding`. The cells are aggregated in parallel and solved on one worker
(block Gauss–Seidel until convergence); λ per level is the same moment estimator as `varianceComponents`
(over the level's contexts) or `priorWeight` under `fixed`, a pseudo-count in rows on every scale (on
`logit` / `log` the ridge is rescaled by the context's mean delta-method weight, so a leaf with `n` rows
keeps weight `n / (n + λ)` as under the other estimators), and a level whose between-context variance
truncates to zero is fixed at 0. A row whose leaf key is null has no estimate; a null key on a coarser
level leaves the row in the intercept and the levels it has (no effect for that level, as at apply time).
The artifact is `<block>__<keys>__<window>__<target>.joint.avro` per keySet × target, holding the
whole-input solution; `share` and unshrunk stats of a joint block still use the per-level statistics.
Under `joint` an `additive` lattice needs no single-key keySets: the solve fits the main effects itself.

**Fixed levels (`fixedLevels`, `structure: additive`).** Some contexts should not be shrunk: a context whose effect
is a property of the whole group of rows sharing it — the level of a session, against which every listing in it
is compared — would, shrunk, hand part of its effect to the entities in it (a strong session's sellers would read
weak). `shrinkage.fixedLevels: [<level>]` (joint only) fits one level of the lattice as fixed effects, λ = 0, with
the intercept; the others are shrunk as usual. `structure: additive` is the lattice of such a model: the main
effects of the keys and the intercept, without the cell of the keys as a level of its own (in `structure: cross`
that cell is a level, which with a row or two per cell only separates noise from noise). The keys still define the
cell the rows are aggregated in.

```yaml
  - name: level
    scope: population
    type: encoding
    keySets:
      - keys: [session_id, seller_id]
        structure: additive                       # session + seller + intercept
    targets:
      - {field: price_rel, stats: [mean]}
    shrinkage: {estimator: joint, scale: identity, weights: varianceComponents, fixedLevels: [session_id],
                output: [composed, deviations, effectiveN, variance]}
    fit: {mode: forward, blocks: {size: P90D}, window: P730D, minBlocks: 4}
```

- **The model**: `y = l_session + a_seller + ε`, the seller effects shrunk with λ = σ² / τ². Every seller is compared
  with the others of its sessions, and every session's level is read from the sellers in it, at once: a session of
  strong sellers is a strong session, which a mean within the session (or a replay that updates one session after
  another) does not see. Only `μ + e_session` is identified; `μ` is reported as the row-weighted mean of the
  sessions' levels and `dev` of the fixed level as the level minus it. A session the model has not seen (the row's
  own, in a forward fit) has no fixed effect: its `dev` is null and `composed` reads the seller in the average
  session, `μ + a_seller`.
- **Null keys**: a row without the fixed level's key takes no part (no fit, `composed` null). Under `structure:
  additive` any other null key leaves the row out of that level only — it is fitted with the levels it has and reads
  `composed` without that level's effect (its `dev` null) — so the order the keys are declared in changes nothing;
  without a fixed level a row needs one of the keys. A lattice with a leaf (`cross`, a chain) needs the leaf key, as
  before.
- **λ (`weights: varianceComponents`)** is estimated by Henderson's method III, one estimate per solve (per
  change point under `forward`): `σ²` from the residuals of the unshrunk fit of both levels, `τ²` from how much the
  seller level reduces the residuals beyond the sessions, both with their exact expectations over the design. The
  one-way moments the joint estimator uses without a fixed level would count the sessions' spread as noise and
  over-shrink. It needs one shrunk level and `scale: identity` (error `encoding.shrinkage.fixedLevels`); a seller
  level without between-seller variance is fixed at 0, as under the moment estimator. `weights: fixed` takes
  `priorWeight` as λ on any scale and with any number of shrunk levels.
  The estimate assumes the sellers are assigned to sessions independently of their effects. When similar sellers
  meet in the same sessions (sessions formed by level, say), the session effects absorb part of the sellers'
  spread, `τ²` comes out small and λ large: the sellers are over-shrunk toward their sessions' levels. A synthetic
  design with strongly assortative sessions gave λ about 24 times the true value. Compare λ with a scale
  estimated another way before you read the seller effects as abilities.
  Under `forward` a change point is solved only when a row can read it: one with fewer than `minBlocks` observed
  blocks at or before it is left out of the fit, so its thin window neither costs a solve nor logs the fallback to
  `priorWeight`.
- **Outputs**: `deviations` (`dev<i>` in lattice order: the fixed level's effect, then the shrunk ones),
  `effectiveN` and `variance` of the **first shrunk level** (not the leaf): `effectiveN` = the seller's rows that
  tell it apart once the sessions are taken out — each row counts `1 − 1/n` of a session with `n` rows, a row alone
  in its session nothing — plus λ; `variance` = `σ² / effectiveN`, the approximate posterior variance of the seller's
  effect (the diagonal of the absorbed system: within 1% of the exact one on a crossed design of 7,000 sessions ×
  14,000 sellers; `τ²` for an unseen seller). `variance` needs `weights: varianceComponents` (σ²).
- **Solve**: the fixed level is absorbed exactly and the shrunk levels are solved by conjugate gradients
  preconditioned with the diagonal — tens of iterations on 10⁵ cells, where the block Gauss–Seidel of the plain
  joint solve can take hundreds over a weakly connected crossed design. The manifest records `fixedLevel`,
  `solver` and `sigma2`. One fixed level at most; at least one level left to shrink, and none whose keys are part
  of the fixed one (fixing the cell of a `cross` would absorb its main effects whole).

**Lookups (`keySets[].lookups`, joint only).** A joint column reads the model at the row's own keys. A lookup reads
a level of the same model — the one the row reads: the whole-input fit, its fold's, its usable block's — at the
context **another column of the row** names, typically a past context held by a `lag` column:

```yaml
  - name: recent
    scope: sequence
    entity: seller
    windows: [{maxEvents: 5}]
    ops:
      - {type: lag, fields: [session_id], k: 2}          # recent_n5_session_id_lag1, _lag2
  - name: level
    scope: population
    type: encoding
    keySets:
      - keys: [session_id, seller_id]
        structure: additive
        lookups:
          - {level: session_id, by: [recent_n5_session_id_lag1, recent_n5_session_id_lag2], read: level}
    targets:
      - {field: price_rel, stats: [mean]}
    shrinkage: {estimator: joint, scale: identity, weights: varianceComponents, fixedLevels: [session_id]}
    fit: {mode: forward, blocks: {size: P90D}, window: P730D, minBlocks: 4}
# level__session_id_seller_id__price_rel__mean__level__recent_n5_session_id_lag1 (and _lag2): the level today's model
# gives the seller's previous session; a row expression price_rel_lag1 - that column is the previous result net of
# the session as the model sees it now — re-read with every later session the other sellers of it ran in.
```

- `level`: a level of the lattice (its token: the key, or the keys joined by `_`). `by`: one column per entry, each
  a field (or a list of fields, one per key of a multi-key level) of the row whose value names the context to read.
  `read: effect` (default) is the level's effect on the transform scale — the `dev` the context's own rows read;
  `read: level` is `μ +` it, the identified quantity of a fixed level (a fixed level's `effect` is its level minus the
  row-weighted mean of the levels).
- Columns `<...>__<stat>__<read>__<by fields joined by _>`, float64. The `by` fields are self inputs of the column:
  a lag column is computed before the fit stage, and its availability is the column's.
- **Null** when the model did not fit that context — outside the window, in a block the row cannot read yet, never
  seen —, when a `by` field is null, and where the row reads no model (`minBlocks`). Unlike a row's own unseen
  context on a shrunk level (whose effect is the prior's 0), a lookup asks what the model fitted for a context, so an
  unfitted one has no value.
- It reads a model, it is not an as-of join: the value for a past session changes as later blocks re-fit it (that is
  the point of re-reading it), and a row only ever reads a model fitted on blocks it may read. Error
  `encoding.keySet.lookups` (an unknown level / read / parameter, a missing or empty `by`, a `by` entry of the wrong
  arity, a non-joint keySet, a keySet whose targets have no statistic the joint estimator fits — `count` / `share`
  only); an unknown `by` field is `reference.unresolved`. A `block.column` spelling of a `by` field is named by its
  column part.
- The value is matched as text: a `by` field must hold the context the way the level's key does (a lag of the key
  field does; an integer key read from a float64 column, `1` against `1.0`, never matches and reads null).

**Families.** Shrinkage adds pseudo sufficient statistics inherited from the parent, so on the identity
scale the Gaussian, Beta-Binomial (`rate` of a 0/1 target) and Gamma-Poisson (`mean` of a count target)
posterior means coincide — `parent + n / (n + λ) · (ȳ − parent)` — and the one-way moment estimator of λ is
also the Beta-Binomial (Kleinman) moment estimator, so `family` changes neither the value nor λ of a
scalar statistic; it is derived from the stat (`mean` → gaussian, `rate` → betaBinomial, `distribution` →
dirichletMultinomial) and recorded in the lineage, and an explicit family must fit the stat
(`encoding.shrinkage.family.stat`). The conjugate closed forms need `scale: identity`: on `logit` / `log`
the derived family of `mean` / `rate` is gaussian (Gaussian shrinkage of the transformed statistics with a
delta-method weight, the spec's rule 7 — the lineage records `gaussian`), a *declared* conjugate family
there is an error (`encoding.shrinkage.family.scale`), and a `distribution` is emitted unshrunk with a
warning of the same code. `distribution` under shrinkage is the Dirichlet-Multinomial case:
each level's per-category counts shrink toward the (leave-node-out) parent distribution,
`p(level) = (counts + λ · p(parent)) / (n + λ)`, and the composed column is a map of probabilities over the
categories seen at any level — chain lattices only (`encoding.shrinkage.family.lattice`), `backoff` only,
expanding only, with `priorWeight` as λ (`varianceComponents` has no scalar target to estimate from,
`encoding.shrinkage.weights.distribution`) and no `deviations`.

A feature must not reuse the name of an input field (in-place overwrite is rejected). Generated column
names: row `<name>` (datetime `<name>_<derive>[_sin|_cos]`), context
`<name>_<field>_<op>`, sequence `<name>_<window>_<field>_<op><param>` (window token: `n5`, `365d`,
`365d_n20`, `all`), encoding per `naming` (empty segments collapse). `output.prefix` is prepended; columns
that are only usable offline get a leading `_` and are not emitted.

Inline `expr` in sequence ops and encoding targets is evaluated per past row (no `$self`); expressions are
numeric (Lucene expression syntax), predicates and window filters use the SQL-like
[Filter](../common/filter.md) syntax. In an expression a null field is NaN, which most operations carry through:
`coalesce(a, b, ...)` (2 to 8 arguments) gives the first argument that is a number — a null or an infinite value
falls through to the next — and null when none is, e.g. `coalesce(bid_10m, bid_60m, start_price)`.

### Weighted aggregates (sequence `aggregate` with `weightBy`)

A window `filter` selects past events 0 / 1 (`category = $self.category`); on sparse histories — a new
seller, a listing unlike the earlier ones — an equality filter leaves nothing. `weightBy` keeps every
event and weighs it by how similar it is to the current row instead:

```yaml
- name: similar
  scope: sequence
  entity: seller
  windows: [{maxAge: P365D}]
  ops:
    - type: aggregate
      field: sold
      funcs: [count, mean]
      weightBy: "exp(-abs(start_price - $self.start_price) / 50)"   # the event's fields by name, the current row's as $self.<field>
      as: near                                                      # similar_365d_near_count / _mean
```

- The expression is numeric (the row `expr` syntax; operands numeric / bool). A name reads the **past
  event**, `$self.<field>` reads the **current row**; a weight without `$self` is a plain per-event weight.
  A **string** operand is compared by identity — the expression reads a stable hash of the text, so
  `category == $self.category ? 1 : 0.25` (a category match) is exact and `!=` too, while `<`, `>` and
  arithmetic over it are meaningless (info `sequence.weightBy.identity`; reading a string operand outside
  `==` / `!=` is the same code as an **error**). A numeric-looking text is read as its number, so `"007"`
  and `"7"` are the same category: hash-compare the values you mean to compare, or declare the field
  numeric.
- `weightBy` on the **block** is the default of its aggregate ops (an op's own `weightBy` wins): one kernel,
  written once, for several aggregates. A block with no aggregate op ignores it with a warning
  (`sequence.weightBy.block`), and an aggregate op whose `funcs` have no weighted form (`min` / `max` /
  `first` / `last`) is left unweighted and reported under the same code — declare the weight on the op, or
  split those funcs into their own block.
- An event contributes when its value is present (not null / NaN / ±Infinity) and its weight is a positive
  finite number. A null operand on either side, a NaN and a weight ≤ 0 contribute nothing — so a current row whose `$self` field
  is null gets `count` 0 and null for the rest.
- Funcs: `count` = Σw (the *effective count*, **float64** — 0 when nothing contributes), `sum` = Σw·x,
  `mean` / `avg` / `rate` = Σw·x / Σw, `std` = the weighted population deviation (two contributing events at
  least). With every weight 1 these are the plain aggregates. `min` / `max` / `first` / `last` have no
  weighted form (`sequence.weightBy.func`). Without a `field`, `count` weighs every visible row.
- `weightBy` composes with the window (`maxAge`, `maxEvents`, `filter` — the window selects first, then the
  weights apply) and is only defined on `aggregate` (`sequence.weightBy.op`).
- **Availability**: the event side follows the sequence rule (an outcome read from past events shifts the
  window like any other past input); the `$self` side must be known at `predictAt` — `$self.<outcome>` is
  an `availability.violation`.
- **Cost**: the weights differ for every (row, event) pair, so no running statistic can serve them: the
  aggregate scans its window for every row (info `sequence.weightBy.scan`) instead of the O(1) incremental
  update of a plain aggregate. Give the window a `maxAge` or `maxEvents`; without either the column keeps
  the key's whole history and is listed by the `sequence.window.unbounded` hint.
- A plain and a weighted aggregate of one field in one block would share a column name: set `as:` on one.
- Diagnostics: `sequence.weightBy.op`, `sequence.weightBy.func`, `sequence.weightBy.type` (an operand that
  is neither numeric / bool nor a string — a timestamp, say), `sequence.weightBy.parse`,
  `sequence.weightBy.identity` (info: string operands compared by identity; error: one read outside
  `==` / `!=`), `sequence.weightBy.block` (warning: the block's default applies to no aggregate op, or not
  to an op whose funcs have no weighted form).

### Naming, conditions and placement notes

- `as:` on a sequence / context op names the output column segment: for `sinceEvent` / `countMatch` it replaces
  the op suffix (`<block>_<window>_<as>[_<unit>]`), otherwise the field segment — which is how an inline
  `expr` avoids the anonymous `<block>__e{n}` name. That `n` counts expressions across the whole spec, so adding
  or removing an earlier one renames the columns: name an op `expr` with `as:` (`sequence.expr.anonymous` lists the
  unnamed ones). On an encoding target `as:` replaces the target name
  (`<block>__<keys>__<as>__<stat>`).
- `as:` on a **window** names the window segment, which is otherwise derived from its bounds (`365d`, `n20`,
  `365d_n20`, `20trading`, `all`). A `filter` has no token of its own, so a filter-only window is `all` — the
  name of the unconditional window — and the two are a `column.duplicate` in one block until the filtered one
  is named: `windows: [{}, {filter: "category = $self.category", as: byCategory}]` gives `<block>_all_…` next
  to `<block>_byCategory_…` (the statistic over everything and the one per pool, whose gap is the usual
  feature — for a `rating` too). On a keySet's window the name is the `{window}` segment.
- `as:` on an encoding **keySet** replaces the `{keys}` segment (the keys joined by `_`):
  `- {keys: [grade_all_condition_grade_lag1, grade_all_condition_grade_lag2], structure: sequence, as: gradePath}`
  emits `<block>__gradePath__<target>__<stat>` instead of a name that repeats every lag column — and it lets
  one block declare the same keys twice (a raw statistic next to its shrunk lattice). Only the emitted names
  change; the hidden level statistics keep their key-derived names (the keySets of a block share them) — and so
  does the `estimator: joint` fit, so the same keys twice under `joint` read one solve: with the same lattice
  and shrinkage that is the point, and when they differ it is an error (`encoding.shrinkage.joint`; declare
  them in separate blocks).
- Both are names of letters, digits and `_` starting with a letter (`window.as`, `encoding.keySet.as`). They
  are part of the spec, so renaming changes the plan hash like any other rename of an output. One window name
  is one window: two windows of a block named the same must select the same rows (same `maxAge` / `maxEvents` /
  `clock` / `filter`), since the statistics behind the name are shared (`window.as`).
- **Window edges.** A past sequence window (and an expanding keySet window) reads the key's rows with event time in
  `[t − maxAge, t − shift]`, both edges included (on a calendar clock the far edge is the tick rule of *Calendar
  clocks*), where `t` is the row's `time.field` and `shift` its `windowShift` (0 without one) — `maxAge` is
  measured from `t`, not from the shifted near edge, so a shifted window spans `maxAge − shift`. A row sharing `t`
  is never read whatever the tie-break (`orderTieBreak` orders rows, it does not make them visible to each other),
  so two events at exactly the same time never see each other, while an event exactly `maxAge` before `t` is in.
  A `filter` then selects among those rows, and `maxEvents` keeps the last `n` of what is left. A `direction: future`
  window is the mirror image: `(t, t + maxAge]`, never shifted, `maxEvents` keeping the *nearest* `n` (see *Labels
  over the future*).
- **Ties in context ops.** `rank` is the competition rank — 1 + the number of rows of the group with a strictly
  larger value, so tied rows share the best rank and the next rank skips (1, 1, 3) —, and `percentile` is the share
  of the group's rows whose value is at most the row's own, ties included (a group whose rows all tie reads 1.0 on
  every row). Both compare with the group's rows that have a value (a row without one reads null), and `excludeSelf` takes
  the row itself out of that set — so under `excludeSelf` a row whose group has no other row with a value reads null.
- `countByValue` / `ratioByValue` produce a `map` column by default; with `values: [...]` they produce one
  numeric column per value (`<block>_<field>_countByValue_<value>`, absent value = 0 / null ratio). Prefer
  `values` when the output goes to a sink such as BigQuery or straight into a model. An encoding target's
  `distribution` stat follows the same rule (`targets[].values`, see *Encoding stats*).
- Window `filter` and op `predicate` texts are parsed at compile time. A column whose name is a keyword of
  the condition grammar (`rank`, `order`, ...) is quoted automatically with backticks (reported as
  `predicate.quoted` / `filter.quoted`); you can also write `` `rank` <= 3 `` yourself. A condition that
  does not parse is a compile error (`predicate.parse` / `filter.parse`), not a worker failure.
- With `output.groupBy`, group-constant context columns (`countByValue`, `ratioByValue`, `entropy`,
  `groupSize` without `excludeSelf`) are placed on the **parent** record, not in the child array — look for
  them next to the group keys (`placement: parent` in the plan's column list).
- Hints such as `sequence.aggregate.encoding` are reported once per block.

### Rows of a context group (context `filter`, op `expr`)

A context block's `filter`, and an op's own `filter`, select the rows of the group an op reads. The selected rows
are the group as far as the op knows: a `shareOfTotal` divides by their total, `rank` / `zscore` / `percentile`
compare among them, `groupSize` counts them, a `softmax` normalises over them and the group solvers fit them. A row
that is not selected reads **null** in the op's columns. With both, a row must meet both.

```yaml
- name: bid_share
  scope: context
  context: session
  filter: "grade = 1 AND channel != 2"              # every op of the block
  ops:
    - {type: shareOfTotal, expr: "1 / bid_10m", filter: "bid_10m > 0 AND bid_60m > 0", as: bid10}
    - {type: shareOfTotal, expr: "1 / bid_60m", filter: "bid_10m > 0 AND bid_60m > 0", as: bid60}
```

- The condition uses the SQL-like [Filter](../common/filter.md) syntax, as a sequence window's `filter`, and is
  parsed at compile time (`filter.parse`). It is read on each row of the group by that row's own fields: `$self` has
  no meaning there (`context.filter.self`). A row whose field is null fails a comparison — `!=` included.
- The fields the condition reads are inputs of every column of the op, so their availability is the column's, as a
  field's would be: a condition on an outcome makes the column a violation.
- A filtered op is not group-constant (the rows outside it read null), so with `output.groupBy` it stays on the
  child record (`groupSize` and the value counts without a filter go to the parent). With `nullPolicy: indicator` every
  filtered column gets its `<name>_isnull` flag. An `expr` on an op that reads no field (`groupSize`) is not
  evaluated (`context.op.expr`, warning).
- An op's `expr` is a numeric expression evaluated on each row of the group and read like a field (`fields` may be
  given as well, without `as`: it replaces the field segment of every column of the op, so they would collide). A null or non-finite result is a missing value: `1 / bid` on a row with a bid of 0 takes no part
  in the total and reads null. Name it with `as:` — without it the column is named by the spec-wide anonymous
  counter (`<block>__e{n}`, `context.expr.anonymous`). `$self` is not allowed (`context.self`).
- `filter` belongs to context blocks: on a row, sequence or population block, or on their ops, it is an error
  (`filter.scope`) — a sequence or a population window selects past rows with `windows[].filter`, and a row
  expression writes the condition into the value (`cond ? x : null`).

### Group softmax (context op `softmax`)

Turns a per-row score (a model output from an `onnx` step, say) into a probability that sums to 1 within
the context, on top of an optional baseline — the serving-side counterpart of a model trained with a
group softmax and `init_score = log(baseline)`:

```
p_i = w_i · exp(f_i / T) / Σ_j w_j · exp(f_j / T)      w = offset value (1 without offset), T = temperature
```

| parameter | meaning |
|---|---|
| `field` | the score column (numeric) |
| `offset` | a `baselines[].name` or a numeric column, read **in probability space** (a `share(...)` baseline is one). `offsetScale: log` takes `exp` first (−∞ / NaN → null) |
| `temperature` | constant > 0 (default 1); `temperatureFrom: <uri>` reads it from a calibration document at assembly (a bare number, or JSON with `temperature` / `T`). The document is outside the plan hash (no fit depends on it); the resolved value and the document hash are in the manifest (`externals`) and the output hash |
| `scoreNull` | `zero` (default: a null score falls back to 0, i.e. to the offset's probability; with `nullPolicy: indicator` a `<name>_scoreNull` flag says so) \| `null` (the row's output is null and the row leaves the denominator). YAML reads an unquoted `null` as a null value; the transform takes a present key with a null value as the keyword `null`, so `scoreNull: null` and `scoreNull: "null"` are the same |

Null handling, matched to a training-side normalisation that drops NaN from the sum: a **null offset**
makes the row null and removes it from the denominator (the other rows still sum to 1; `nullPolicy:
indicator` adds `<name>_isnull`); an **offset of 0** gives p = 0 and stays in the denominator as 0. The
column inherits its availability from the score and the offset, and the offset's `validFor` (a market
price expires; so does the probability). With f = 0 and T = 1 the output equals the renormalised offset.
`excludeSelf` has no effect. Row / context only, so the op works in streaming (an `onnx` → `feature`
→ sink serving chain).

### Rating probabilities (context op `ratingProb`)

A rating carries its own definition of a win probability: the Plackett–Luce contest a `plackettLuce`
rating is updated with, read forward. `ratingProb` evaluates it over the rows of the group — "the
probability the rating model gives this row" — on the same scale as a market share, so the two can be
compared directly (`ln(p_rating / p_market)` is the rating's disagreement with the market, the natural
feature for a model whose initial score is the market's log share):

```yaml
- name: strength                    # a team rating (see Teams above): seller + agent
  scope: sequence
  entity: seller
  ops:
    - {type: rating, field: final_price, context: session, order: descending, as: duo,
       with: [{entity: agent, mu: 0, sigma: 4}], team: [mu, sigma]}
- name: contest
  scope: context
  context: session
  ops:
    - {type: ratingProb, field: strength_all_duo_team_mu, sigma: strength_all_duo_team_sigma, beta: 4.1667, as: pWin}
    # contest_pWin_ratingProb: exp(mu_i / c) / Σ_j exp(mu_j / c), c² = Σ_j (sigma_j² + beta²) over the session
```

| key | value |
|---|---|
| `field` | the strength: a rating's `mu` (a player's, or a team's `team_mu`) — any numeric column |
| `sigma` | the column of each row's uncertainty (the matching `sigma` readout); optional — without it every row's uncertainty is 0 and `c² = n · beta²`. It belongs to one strength: an op that names a `sigma` takes one `field` (an op over several fields would read every field's contest with the same uncertainty — declare one op per field) |
| `beta` | required, > 0: the performance noise of the rating the field comes from (its `beta`, by default half the prior's `sigma`: `25 / 6` for the default prior) |
| `offset` | optional: a benchmark the probability is read against — a `baselines[].name` or a numeric column, read **in probability space** like a `softmax` offset: `p_i = w_i · exp(mu_i / c) / Σ_j w_j · exp(mu_j / c)`. A row without a finite, non-negative offset reads null and leaves the contest (its uncertainty too); an offset of 0 reads 0 and adds no uncertainty to `c` either — the rating's `ln 0` offset keeps that row out of its contest, so the two scales agree |
| `offsetScale` | `probability` (default) \| `log`: the offset is `ln w` (`exp` is taken first). The column a rating reads with `offsetUnits: logit` needs `log` here (a warning says so; `offsetUnits` itself is the rating op's parameter and an error on this op) |

`c` is the contest's own scale — `sqrt(Σ (sigma² + beta²))` over the rows taking part — so it is a
`softmax` whose temperature the group decides: the same gap in `mu` is worth less in a large or an
uncertain field, as the rating's update sees it (the update also adds the per-contest drift `tau²` to each
variance; the `sigma` readout does not carry it). A row without a finite `mu` (or `sigma`, when a
column is named) reads null and leaves the contest (the others still sum to 1; `nullPolicy: indicator`
adds `<name>_isnull`); a contest of one row reads 1. `excludeSelf` has no effect. The column inherits
its availability from the field and the `sigma` column, so a probability over a rating is as available
as the rating. `bradleyTerry` ratings have no closed-form win probability over a field of more than
two; the Plackett–Luce read is the sensible one for them too (both share `mu` and `sigma`).

**Against a benchmark (`offset`).** A rating updated with a log-odds offset (`offsetUnits: logit`, the
benchmark's `ln p`) rates only what the benchmark does not already say; its probability is the benchmark
times the strengths, which `offset:` reads with the same column — `offset: market_p`, or `offset: market_logp,
offsetScale: log`. The column then carries the benchmark's availability and `validFor` too (a price expires).
The two scales differ by the drift: the update's `c` adds each row's per-contest `tau²` (or its `tauBy`), which the
`sigma` readout carries only under `tauPer`. With a `tau` that is not small beside `sigma` and `beta`, pass the
drifted uncertainty as `sigma:` instead — a row `expr` `sqrt(sigma² + tau²)` — or the read-back is slightly sharper
than the contest the rating was updated with. `offsetScale` without an `offset` is an error (a `softmax` warns).
`ln(p_rating / p_market)` of that column is the rating's **excess over the benchmark**, free of the benchmark's
level: a row expression, or the input of a model whose initial score is the market's log share.

```yaml
- name: market
  scope: row
  expr: "ln(market_share)"                    # the benchmark as a log-odds, known at predictAt
- name: strength
  scope: sequence
  entity: seller
  ops:
    - {type: rating, field: final_price, context: session, order: descending, as: net,
       offset: market, offsetUnits: logit}     # the strength the market does not price
- name: contest
  scope: context
  context: session
  ops:
    - {type: ratingProb, field: strength_all_net_mu, sigma: strength_all_net_sigma, beta: 4.1667,
       offset: market, offsetScale: log, as: pNet}
- name: excess
  scope: row
  expr: "ln(contest_pNet_ratingProb / market_share)"
```

### Match probabilities (context op `poissonProb`)

A `poisson` rating carries its own model of a match: each side's score is Poisson at `exp(attack_i − defence_j +
offset_i)`, the two scores independent, Dixon–Coles dependent (`rho`) or bivariate Poisson (`covariance`).
`poissonProb` reads that model forward over the two rows of a group — the match the ratings predict, before it is
played — on the scale of a market: expected scores, the probability of each result, the total over a line, both
sides scoring.

```yaml
- name: skill
  scope: sequence
  entity: side
  ops:
    - {type: rating, field: score, context: match, method: poisson, rho: -0.1, offset: side_shift, as: dc}   # skill_all_dc_attack / _defence
- name: result
  scope: context
  context: match
  ops:
    - {type: poissonProb, field: skill_all_dc_attack, defence: skill_all_dc_defence, rho: -0.1, offset: side_shift,
       funcs: [expected, win, draw, lose, over], over: [2.5, 3.5], as: p}
    # result_p_expected / result_p_win / result_p_draw / result_p_lose / result_p_over2p5 / result_p_over3p5
```

| key | value |
|---|---|
| `field` | the row's **attack** rating (a `poisson` rating's `attack` readout — any numeric column read as a log rate). One field per op: the `defence` belongs to it |
| `defence` | required: the column of the row's **defence** rating (the matching `defence` readout). A side's rate is `exp(attack_i − defence_j + offset_i)`, its attack less the *opponent's* defence |
| `offset` | optional: the column of the row's shift of the log rate — the same column the rating read as its `offset` (a home advantage: `ln` of the rate ratio; `ln` of the typical score when the rating has one, see *no intercept* above). A `baselines[].name` or a numeric column; no `offsetScale` / `offsetUnits` (the scale is the rating's, an error) |
| `rho` / `covariance` | the dependence of the two scores, **as the rating declared it** (the probabilities are of the model the ratings were fitted with; a value other than the rating's is a warning): `rho` in (−1, 1) reweights the four low-score results, `covariance` in [0, 10⁴] adds a common Poisson component of that mean to both scores. One of them; both 0 (default) = independent scores |
| `funcs` | default `[expected, win, draw, lose]`: `expected` — the side's expected score (`λ_i`, plus `covariance`); `win` / `draw` / `lose` — the probability the side scores more / the same / less than the other; `over` — the probability the **total** exceeds each line of `over` (one column per line, `_over2p5`); `bothScore` — both sides score at least once |
| `over` | the lines of `over` (distinct, finite, ≥ 0; default `[2.5]`: a total of three or more). Declaring it implies the `over` func |
| `as` | the name segment: `<name>_<as \| field>_<func>` (`_over<line>` with `.` as `p`) |

A group is a match when **exactly two** of its rows carry a finite attack, defence (and offset, where one is
named); every other group — one row, three, a side without a rating — reads null in every column (a third row
without a rating is not a side: the two rated rows are still a match). A rate that is not a positive number up to
`10⁴` reads null too (the result law is summed over the Poisson masses, about `λ + 12√λ` terms per match). Under
`covariance` the common part cancels in the difference of the scores, so `win` / `draw` / `lose` are those of the
independent model at the own rates — the Skellam law — while `expected` and `over` carry it (the total, twice).
Under `rho` one mass `λ_0 λ_1 ρ e^(−λ_0 − λ_1)` moves out of the 0–0 and 1–1 cells into 0–1 and 1–0 (a negative
`rho`, the other way: more draws), the marginals and the expected scores unchanged; a `rho` that would make a
reweighting factor non-positive at these rates is left out, as the rating leaves it out of its update. The result
is a pure function of the two sides (whatever order the rows arrive in), `win` of one side is `lose` of the other,
and the three results sum to 1. `excludeSelf` has no effect (warning). The columns inherit the availability of the
attack / defence columns and of the offset, so the probabilities are as available as the ratings: a context block
over the match reading sequence columns, like `ratingProb`.

**Reading it against a market.** `expected` is the model's expected score; `ln(p_win / p_market)` of the `win`
column is the model's disagreement with a three-way result price, `over` against a totals line. The probabilities
are of the rating's state **before** the match (the sequence columns are strictly past), at the prior for two
unrated sides (rates `exp(offset)`, 1 without one — the no-intercept rule above: a `poisson` rating of large scores
needs the `ln` of the typical score in its `offset`, and this op the same column).

Diagnostics: `context.poissonProb.field` (one field per op), `context.poissonProb.defence` (required, numeric),
`context.poissonProb.offset` (a baseline name or a numeric column), `context.poissonProb.offsetScale` (`offsetScale`
/ `offsetUnits` do not apply), `context.poissonProb.dependence` (`rho` in (−1, 1), `covariance` in [0, 10⁴], not
both non-zero), `context.poissonProb.func` (known, distinct), `context.poissonProb.over` (distinct finite lines ≥ 0),
`context.poissonProb.excludeSelf` (warning), `context.poissonProb.rating` (warning: the field is a rating readout but
not a `poisson` rating's `attack`, `defence` is not that rating's `defence` readout, or `rho` / `covariance` /
`offset` differ from what the rating declared).

### Group solvers (context ops `residualize`, `harville`, `svd`)

Three context ops fit a small model over the rows of the group and hand each row its part of the solution:

```yaml
- name: neutral                     # what is left of the score once the group's dependence on the market is taken out
  scope: context
  context: session
  ops:
    - {type: residualize, field: model_score, against: [log_market, quantity]}   # neutral_model_score_residualize
- name: placed                      # from win probabilities to "within the first k"
  scope: context
  context: session
  ops:
    - {type: harville, field: prob_pWin_softmax, as: p, top: [2, 3], discount: [0.81, 0.65]}   # placed_p_harville_top2 / _top3
    - {type: harville, field: prob_pWin_softmax, as: race, top: [2, 3], shape: 2}            # the gamma race model (Stern) instead of the discount
- name: shape                       # where each row sits on the group's main axes of variation
  scope: context
  context: session
  ops:
    - {type: svd, fields: [log_market, quantity, model_score], rank: 2, standardize: true, funcs: [scores, residualNorm], as: pc}   # shape_pc_z_0 / shape_pc_z_1 / shape_pc_z_residnorm
```

- **`residualize`** regresses `field` on the `against` fields (one name or a list; input fields or columns),
  with an intercept, **over the rows of the group**, and returns each row's residual — the *neutralised*
  value: uncorrelated with every regressor within the group, mean 0. A row takes part when the field and every
  regressor are present (null otherwise); a group needs at least `p + 2` such rows (`p` regressors) or every
  row reads null — with fewer the fit passes through the points. A regressor that is constant in the group, or a
  combination of the others, is left out (the residual is the same). Against a single constant the residual is
  the deviation from the group mean. With the block's `excludeSelf: true` every row is fitted on the **other**
  rows (leave-one-out: a prediction error rather than an in-sample residual; one more row is needed) — read
  off the one fit of the group, so it costs no more than the in-sample residual. A row the fit runs exactly
  through (it alone decides its own fitted value) reads null.
  The key is `against`, not `on` (a YAML 1.1 boolean). `against` may name a column an **earlier op of the same
  block** produces (the ops of a block run in the order they are declared) or a column of another block; a name
  declared later in the same block is not yet a column and is reported as an unknown regressor.
- **`harville`** reads `field` as win probabilities (any non-negative strengths: they are normalised over the
  group, so implied probabilities that sum past 1 are fine) and returns, for each `k` in `top` (1..3, default
  `[2, 3]`), the probability of finishing **within the first k places** by the Harville forward computation —
  the winner is drawn by `p`, the next place among the rest in proportion to their strengths, and so on.
  `discount: [λ2, λ3]` raises the probabilities to `λ` when the 2nd / 3rd place is drawn (default 1 = plain
  Harville; values below 1 flatten the later places, which plain Harville gives too readily to the
  favourites). A null or negative value takes no part (null out), a 0 can only lose while a row with strength
  is still running; once the remaining rows are all 0 they share the place in equal parts, so every place is
  taken by exactly one row and in a group with at most `k` rows everyone is within the first k. Columns:
  `{block}_{field}_harville_top{k}` (`as` replaces the field segment). `excludeSelf` has no effect.
  **`shape: r`** replaces the forward computation by the **gamma race model** (Stern 1990): each row's running
  time is Gamma(`r`, rate θ), the fastest finishes first; the rates are calibrated per group so that the model's
  win probabilities equal the input, and "within the first k" follows by numerical integration (place 1 is the
  input exactly, the other places accurate to about 1e-6; every place sums to k over the group). `shape: 1` is the
  exponential race — Plackett–Luce, exactly Harville (served by the closed form). A larger shape narrows the
  running times around their means, so a favourite that does not win is less sure of the next places than Harville
  says — the bias the `discount` exponents approximate — and a shape below 1 is the opposite. Zero, missing and
  negative rows follow the conventions above, and rows of equal value read the same. `shape` is a number in
  [0.05, 1000] (outside it the race cannot be solved; at 1000 a running time spreads by 3% of its mean, the
  normal model in all but name). `shape` and `discount` are not combined (`context.harville.shape`).
- **`svd`** reads two or more numeric `fields` **together** — the rows of the group as vectors over them — centres
  them with the group's means (and divides by the group's standard deviations under `standardize: true`: the
  correlation matrix's components, for fields of unlike scale) and projects every row on the leading `rank`
  principal components of the group (default 1, at most the number of fields): a PCA **per group**, fitted on the
  rows of that group alone, where the population `svd` fits one on the whole input. Funcs (default `[scores]`):
  `scores` — one column per component, `<name>_<as | fields joined>_0` carrying the most variance (`_z` after the
  segment under `standardize`, as the sequence `covariance` names its standardized readouts: an op with it and one
  without over the same fields are two sets of columns), each component
  oriented so its largest loading is positive — the first field's on a tie, as in a group of two standardized
  rows where every loading has the same size (the same field dominating two groups gives their scores one sign);
  `residual` — what the components do not explain of the row, one column per field (`_resid_<field>`) in the
  field's units; `residualNorm` (`_residnorm`) — the Euclidean length of that residual, how atypical the row is for
  the group's structure; `absorption` (`_absorption`) — the share of the group's variance the `rank` components
  carry (1 with every field's worth kept), one value for the group. A row takes part when every field is present
  (null otherwise, in every column: the readouts are over the same rows); a group needs `rank + 1` such rows or
  every row reads null (with fewer, the last components carry no variance and point anywhere). At exactly
  `rank + 1` rows the components pass through the points: the scores are still their coordinates, but the
  residual is 0 and `absorption` 1 — read those two from groups of `rank + 2` rows or more, and keep `rank` below
  the number of fields for them (with every component kept they are constants on every row:
  warning `context.svd.rank`). A group without variance reads scores 0 and no `absorption`. The result does not depend on the order the rows arrive in. `excludeSelf` has no
  effect (`context.svd.excludeSelf`). The parameter is `rank`, as for the population svd (`components` is the
  sequence `covariance`'s). Scores are in the fields' units (or standard deviations): read them relative to the
  group's scale when groups differ in spread, or standardize.
- **A residual does not remove its regressors from the model.** The residual is `field − a − b · against`
  within the group, so a model that is given the residual **and** `field` (or anything monotone in it within the
  group, such as its `zscore`) can rebuild `against`'s position in the group from the two. That is harmless when
  `against` is a feature anyway — and it defeats the purpose when `against` is kept out of the features **on
  purpose**: a market or baseline that enters the model as an offset / initial score (the setup the `softmax`
  op and `output.roles.baseline` serve) comes back in through the residual, and the gain it shows is the
  baseline's, not the score's. There, check the residual against a control that holds `against` itself: if
  the control does as well, the residual carries the baseline. Emit the residual **without** the raw field and
  the model has nothing to rebuild `against` from: `output.exclude` when the field is a column this transform
  computes, `output.passThrough` (`keys` / `none`) when it is an input field — `exclude` matches emitted
  columns only and never drops a pass-through input (it reports `output.exclude.unmatched` instead).
- **Choosing `discount`.** The stronger a row, the more plain Harville overstates its probability of finishing
  within the first three. `[0.81, 0.65]` (the example above) is a measured starting point for fields of eight
  to eighteen: on one such dataset it had the best log loss of the within-first-three probabilities among the
  variants tried, where plain Harville put the strongest rows ten points above their realised rate. The best
  exponents depend on the field size and on the domain: fit the two numbers outside the pipeline against
  realised placings when they matter.
- **`shape` or `discount`.** Both correct the same bias; `discount` is the power approximation of a race model
  (Lo and Bacon-Shone's λ, τ), `shape` the model itself. One `shape` holds across field sizes — the exponents
  that approximate it do not (they were fitted for fields of eight to eighteen) — and it is interpretable: the
  relative spread of a running time is `1 / sqrt(shape)`. Published fits of the gamma model put the shape between
  about 2 and 4 (Henery's normal model is the large-shape limit); start at `2`, and fit it against realised
  placings as you would the exponents. The price is compute: see *Cost*.
- **Cost.** The group is solved in memory on one worker: `residualize` is linear in the group size (with or
  without `excludeSelf`), `svd` linear too (one k × k eigendecomposition per group and op, shared by its
  columns), `harville` quadratic for the 2nd place and cubic for the 3rd — the places asked for
  in one `top` are one pass, not one per place. With `shape` the group is calibrated numerically (Newton on the
  rates, each step a quadrature pass of a few hundred nodes, quadratic in the group size): about 1–10 ms per group
  of eight to eighteen rows, so a million groups is an hour or more of worker CPU, spread over the workers the
  context stage runs on. `maxGroupSize` (default 64) is read by `harville` only: a group
  with more valid rows reads null (info `context.op.groupSolver`; on `residualize` / `svd` the key is ignored with
  a warning, since they read every row of the group whatever its size). The result does not depend on the order
  the rows of a group arrive in.
- All three are row / context only (streaming-capable) and inherit the availability of every field they read.
  Under `nullPolicy: indicator` each of their columns gets an `_isnull` companion column (a group can read null
  as a whole).
- Diagnostics: `context.residualize.against` (missing, non-numeric, repeated, or the field itself),
  `context.harville.top` (distinct integers in 1..3), `context.harville.discount` (at most two positive
  exponents), `context.harville.shape` (a number in [0.05, 1000]; not beside `discount`), `context.op.maxGroupSize`
  (≥ 2; a warning on `residualize` / `svd`), `context.svd.fields` (two or more distinct numeric fields),
  `context.svd.rank` (in [1, the number of fields]; `components` is not its name; a warning when `rank` keeps
  every component and the funcs read more than the scores), `context.svd.func`,
  `context.svd.excludeSelf` (warning).

### Array readouts (row, `type: vector`)

A numeric array field (`type: array<float64>` in the sources contract — the within-event series a row
carries: the bids observed before a session, the split times of a run, the levels of an order book)
becomes scalar columns: optional vector → vector **steps**, then one column per **readout**.

```yaml
- name: bid_step
  scope: row
  type: vector
  input: bid_path            # array<float64> (any numeric element type)
  slice: {from: -3}          # 1. elements [from, to); a negative index counts from the end; bounds are clamped
  diff: 1                    # 2. differences of adjacent elements, applied <diff> times
  normalize: mean            # 3. sum | mean | l2 | zscore — rescaled by the vector's own statistic
  resample: 12               # 4. the vector interpolated onto 12 equally spaced positions of its span (a fixed length)
  pad: {length: 12, mode: edge, side: end}   # 4. or extended to 12 elements with its edge value (or zero), at the end (or start); never truncated
  position: unit             # slope / polyfit positions: index (default: 0, 1, 2 …) | unit (index / (n − 1), in [0, 1])
  funcs: [mean, slope, polyfit, vector]
  degree: 2                  # polyfit degree, 1..5 (default 2)
  coefficients: [1, 2]       # the polyfit coefficients to emit (default: every one up to degree)
```

The steps always run in the order slice → diff → normalize → resample / pad; all of them are optional. Readouts:

| func | output | value |
|---|---|---|
| `length` | `<name>_length` int64 | number of elements after the steps (0 for an empty vector) |
| `sum` / `mean` / `min` / `max` / `first` / `last` | `<name>_<func>` float64 | the usual meaning |
| `std` | `<name>_std` float64 | population standard deviation (needs 2 elements — the convention of the sequence / encoding `std`) |
| `argmin` / `argmax` | `<name>_<func>` int64 | index of the first minimum / maximum **within the vector the steps produced** (a slice re-bases it to 0) |
| `norm` | `<name>_norm` float64 | Euclidean length |
| `slope` | `<name>_slope` float64 | least-squares slope over the positions (needs 2 elements; with `position: index` the value of the sequence `trend`) |
| `polyfit` | `<name>_poly0` … `<name>_poly<degree>` float64 | least-squares polynomial coefficients in ascending order, `c0 + c1·p + …` (needs `degree + 1` elements); `coefficients: [1, 2]` emits only those (the level `poly0` is often not a feature) |
| `vector` | `<name>_vector` array<float64> | the vector the steps produced, as an array column: with `resample` / `pad` an array of varying length becomes one of fixed length, which an array `svd` (`input: <name>_vector`) takes; null for the empty vector |

- **Positions.** `index` measures `slope` / `polyfit` per element; `unit` spreads the elements over [0, 1],
  which makes the coefficients comparable between rows whose arrays differ in length.
- **Nulls.** A null array, or an array holding a null / NaN / infinite element, reads null for every
  readout (`length` included): a vector with a hole has no defined readout. A readout that is undefined on
  the vector at hand — too few elements, a `normalize` whose denominator is 0, a non-finite result — is
  null, never NaN. An empty vector (an empty array, or a slice beyond it) has `length` 0 and no other
  readout. A `repeated` input field without a value arrives as the empty array, not as null - and BigQuery
  does not distinguish a NULL array from an empty one, so a row without an array reads `length` 0 there
  while its other readouts are null (no vector readout carries an `_isnull` indicator unless the array field
  declares `validFor`: they are row columns).
  `pad` and `resample` leave the empty vector empty (there is nothing to pad from or to interpolate), so an
  absent array never enters an array `svd` fit as a zero observation: it reads `length` 0 and null for the rest,
  the `vector` readout included. Under `resample` the `length` readout is the resampled length.
- **Availability and lineage** are the array field's own: the readouts are ordinary row columns, so an
  `expr` composes them (`bids_last / bids_mean`), a context / sequence / encoding block consumes them, and
  an array that is an outcome is rejected like any other outcome field (`availability.violation`).
- Several views of one array are several blocks (the whole path and its last three elements, say); relate
  them with an `expr`.
- Diagnostics: `row.vector.input` (not an array of numbers), `row.vector.funcs` (missing / unknown /
  listed twice), `row.vector.slice`, `row.vector.diff`, `row.vector.normalize`, `row.vector.position`,
  `row.vector.degree` (out of 1..5; a warning when `degree` is set without `polyfit`),
  `row.vector.coefficients` (indices outside 0..degree or repeated; a warning without `polyfit`),
  `row.vector.resample` (< 1), `row.vector.pad` (not an object `{length, mode, side}`, an unknown key, a
  missing `length`, a `length` < 1 or a `mode` / `side` outside edge / zero and end / start).

Every parameter is part of the plan hash. The array field itself still passes through to the output
unless `output.passThrough` / `include` drops it, and `type: svd` takes the same kind of field as its vector.

### Rank dependence of a cell distribution (row, `type: dependence`)

How strongly two ordered quantities move together **per key**: the persistence of a value from one event to the
next per category and state, say. An entity's window rarely holds enough events for a rank correlation, let alone
a corner (the sequence `regression` rank funcs need tens of pairs); pooling the rows of a key does, and the
shrinkage of an encoding `distribution` takes care of the keys with few. The block reads a **cell distribution**,
a map keyed `"<x>|<y>"` (a `cross` of two ordered codes, such as two `bin` indices) holding a share or a count per
cell, and emits one FLOAT64 column `<name>_<func>` per func:

```yaml
- name: persist
  scope: row
  type: dependence
  input: steps__category__step__distribution   # an encoding distribution (or a countByValue map) over a cross of two codes
  funcs: [spearman, kendall, quadrantAsymmetry, lowerTail, upperTail]
  q: 0.75                                      # the corners of quadrantAsymmetry / lowerTail / upperTail, in (0.5, 1) (default 0.75)
```

The map is read as the population of a sample in which a cell is a tie in both codes; `x` is the first code of the
key (the first input of the `cross`), `y` the second, and a code's position is its **mid-rank share**
`u = F(code−) + p(code) / 2` (the share below it plus half its own).

| func | value |
|---|---|
| `kendall` | τ_b of the table, `(P_c − P_d) / √((1 − Σ p_x²)(1 − Σ p_y²))`: over a map of counts exactly the sequence `kendall` of the pairs they stand for |
| `spearman` | the Pearson correlation of the mid-rank shares, weighted by the cells: exactly the sequence `spearman` of the same pairs |
| `quadrantAsymmetry` | the mass with both `u < 1 − q` minus the mass with both `u > q`: positive when the codes fall together more than they rise together |
| `lowerTail` / `upperTail` | `P(u_y < 1 − q given u_x < 1 − q)` / `P(u_y > q given u_x > q)`: how often y stays in its corner when x is in its corner. Under independence it is the mass of y's corner (≈ `1 − q`); 1 is full persistence |

- **Corners are whole codes.** A code is in a corner when its mid-rank share is: with five equal-mass bins the
  shares are 0.1, 0.3, …, 0.9, so the default `q` = 0.75 makes the corners the two extreme bins, `q` = 0.6 the
  two outer ones on each side, and `q` = 0.9 leaves them empty. A corner func is null while a corner it reads
  holds no code. That also happens for a key whose extreme bin holds more than `2 (1 − q)` of the mass, since
  the bin's mid-rank share then falls outside the corner. Use at least `1 / (1 − q)` bins.
- **Discretisation shrinks the correlations toward 0.** With five bins a perfect relation reads τ_b = 1, but a
  strong continuous one reads less than its continuous τ. The values are for comparing keys under one binning,
  not for estimating the continuous τ. A copula family's parameter is still a row `expr` over `kendall`, as for
  the sequence funcs.
- **Nulls.** The columns are null when the map is null or empty, and when the map is not a cell distribution:
  a key that is not two numbers joined by `|`, or a negative or non-numeric value. A one-dimensional map such as
  a `transitionStats` distribution is not a cell distribution either. They are also null when either code takes
  a single value. An entry with a null value and a zero-mass cell are skipped. The map may hold shares or counts,
  and it is normalised.
- **Small maps.** The corner funcs carry no minimum count: a map does not say how many rows it holds, since
  shares do not keep the count. An unshrunk distribution or a count map built from a handful of rows reads
  `lowerTail` 0 or 1 and a corner difference of a few rows' mass. Shrink the encoding (`shrinkage`), which pulls a key
  with few rows toward the parent table, or filter on the key's row count (a `count` stat beside the distribution).
- **Availability** is the map's own. An encoding `distribution` reads strictly-past rows, after their settlement
  and ingestion lags. So the cell may hold the row's own **outcome**, and the readout is still a feature. Keep the
  outcome-derived row columns out of the output with `output.exclude`: they are availability violations as features.
- Diagnostics: `row.dependence.input` (not a map of numbers), `row.dependence.funcs` (missing / unknown /
  listed twice), `row.dependence.q` (outside (0.5, 1): error; declared without a corner func: warning).

**Recipe: the persistence of a value per key.** "Does a high price this time follow a high price last time, and in
which categories?" The previous value comes from a sequence `lag`. Each value becomes its forward rank, which is
binned into quintiles and crossed into a cell. The cell's distribution is pooled per category and shrunk toward
the global one:

```yaml
- name: prev
  scope: sequence
  entity: seller
  windows: [{maxEvents: 1}]
  ops: [{type: lag, fields: [final_price], k: 1}]                         # prev_n1_final_price_lag1
- {name: u_prev, scope: population, type: quantileTransform, input: prev_n1_final_price_lag1, fit: {mode: forward, blocks: {size: P7D}}}
- {name: u_now, scope: population, type: quantileTransform, input: final_price, fit: {mode: forward, blocks: {size: P7D}}}
- {name: b_prev, scope: row, type: bin, input: u_prev, edges: [0.2, 0.4, 0.6, 0.8]}
- {name: b_now, scope: row, type: bin, input: u_now, edges: [0.2, 0.4, 0.6, 0.8]}
- {name: step, scope: row, type: cross, inputs: [b_prev, b_now]}
- name: steps
  scope: population
  type: encoding
  keySets: [{keys: [category]}]
  targets: [{field: step, stats: [distribution]}]
  shrinkage: {priorWeight: 20}                                            # a category with few steps reads the global table
- {name: persist, scope: row, type: dependence, input: steps__category__step__distribution, funcs: [kendall, lowerTail, upperTail]}
# output: {exclude: [u_now, b_now, step]}                                # the row's own outcome: not features
```

The previous-value bin plus the readouts give a model the key's persistence without listing the 25 cells. To emit
the cells as well, add `values: ["0|0", "4|4"]` to the target.

### Placebos (`type: noise`, context op `shuffle`)

Information-free columns that go through the same selection / training path as the candidates, to
calibrate a selection threshold (a null column still shows a small positive gain) or to measure
permutation importance without leaving the pipeline:

- **`noise`** (row): `distribution: normal | uniform`, `seed` (required). The draw is a pure function of
  `seed` and the row identity — `time.field` + `orderTieBreak`, the fold rule — so re-runs, workers and
  engine modes agree. Rows sharing the identity share the draw (`row.noise.identity` warns when no
  `orderTieBreak` is declared). Availability: pre-event.
- **`shuffle`** (context): `fields`, `seed` (required). Within each group the field's values are
  reassigned by a permutation drawn from `seed` and the group key, applied to the rows ordered by
  `time.field`, `orderTieBreak`, then the remaining input fields — a pure function of the group's
  content, whatever order the runner delivers the rows. The multiset per group is preserved, the output
  keeps the field's type and **availability** (a shuffled outcome is still an outcome: emitting it is
  the usual violation; as an intermediate consumed by a sequence feature it is fine).

### Shape and series summaries (sequence `aggregate` funcs)

Besides the moments and the extremes, `aggregate` reads scalar summaries of *how* the past values are
distributed and ordered — the descriptive statistics of a short series:

```yaml
- name: price_shape
  scope: sequence
  entity: seller
  windows: [{maxEvents: 30}]
  ops:
    - {type: aggregate, field: start_price, funcs: [skew, kurt, peaks, acf1, pacf2, ar2_1]}
    - {type: aggregate, expr: "start_price - 100", funcs: [zeroCross], as: vs100}   # crossings of a level: subtract it first
```

| func | output | value |
|---|---|---|
| `skew` | float64 | m₃ / m₂^1.5 of the window's values (population moments, the `std` convention); three values at least |
| `kurt` | float64 | excess kurtosis m₄ / m₂² − 3; four values at least |
| `zeroCross` | int64 | sign changes between consecutive non-zero values (a zero has no sign) |
| `peaks` | int64 | strict local maxima — values above both neighbours; the two ends never count |
| `acf<j>` | float64 | sample autocorrelation at lag j (in events), the biased estimator Σ(x_t − x̄)(x_{t−j} − x̄) / Σ(x_t − x̄)²; more than j values |
| `pacf<j>` | float64 | partial autocorrelation at lag j (the last coefficient of the Yule–Walker AR(j) fit) |
| `ar<p>_<i>` | float64 | i-th coefficient (1 ≤ i ≤ p) of the AR(p) model solved from the Yule–Walker equations (Levinson–Durbin) |

- j and p run 1..20. Missing values (null / NaN / ±Infinity) are dropped first: the series is the window's
  present values in time order.
- A window without spread (a constant series, up to rounding) has no `skew` / `kurt` / `acf` / `pacf` / `ar`
  (null, never NaN); `zeroCross` / `peaks` are null only when the window holds no value at all.
- **Cost.** `skew` / `kurt` are sums of per-event contributions (power sums up to order four): they fold
  incrementally and evict under `maxAge` like `mean` / `std`. The series readouts read *neighbouring* values, so
  they are evaluated by scanning the window for every row — give the window `maxEvents` or `maxAge` (a window
  with neither keeps the key's whole history: `sequence.window.unbounded`).
- An unknown func — or a lag / order outside 1..20, an `ar` index outside 1..p — is `sequence.aggregate.func`;
  the message lists what is available.

### Path summaries (sequence general form: `lift` + `summarize`)

Instead of `ops`, a sequence block can summarise its window as a **path**: `lift` names the channels read from
every past event, `summarize.dynamics` the linear recurrence folded over them. The result is a fixed-length
vector per channel, emitted as one FLOAT64 column per component.

```yaml
- name: price_path
  scope: sequence
  entity: seller
  windows: [{maxAge: P365D}]
  lift:
    fields: [start_price, final_price]      # numeric (or boolean) fields / block columns
    exprs:                                  # expression channels (desugared like an op's expr)
      - {expr: "final_price / start_price", as: ratio}   # as: names the channel (a bare string gets the anonymous <block>__e{n})
    timeAugment: true                       # adds the constant channel `time`
  summarize:
    dynamics: {family: lti, measure: exponential, order: 2, halflife: [7, 30], decayBy: time}
# price_path_365d_start_price_exp7_0 .. _2, price_path_365d_start_price_exp30_0 .. _2, ..., price_path_365d_ratio_exp7_0 .. _2,
# price_path_365d_time_exp7_1 .. _2
```

Each component is a weighted mean over the window's present values, `Σ w_i · x_i · b_j(age_i) / Σ w_i` — a
projection of the path onto a basis `b_j` under the measure `w`:

| `measure` | weight w | basis b_j (component j) | parameters | columns per channel |
|---|---|---|---|---|
| `exponential` | `2^(−age / halflife)` | Laguerre polynomial `L_j(ln 2 · age / halflife)` — component 0 is exactly `ewma` | `halflife` (required, a list: one state each), `order` 0..16 (default 0) | order + 1: `_exp<h>_<j>` |
| `fourier` | 1, or `2^(−age / halflife)` with a `halflife` | the constant (`c0`), then `cos` / `sin(2π k · age / period)` for k = 1..order | `period` (required), `order` 1..16 (default 1), `halflife` (optional) | 2·order + 1: `_fourier<P>_c0`, `_c<k>`, `_s<k>` (`_fourier<P>h<h>_…` when damped) |
| `legendre` | 1 | shifted Legendre polynomial `P_j(2u − 1)`, u = position over the window's own span (first event → 0, now → 1) | `order` 0..8 (default 3) | order + 1: `_leg_<j>` |

- **The clock** (`decayBy`): `events` (default) measures age in events — the newest past event is 0, as `ewma`
  counts — and `time` in days. On `time`, `fourier` and `legendre` measure age from the current row's time
  (`legendre`: u = (event − first event) / (row − first event)), while `exponential` measures it from the newest
  past event: its higher components would otherwise grow with the entity's inactivity (≈ (gap / halflife)^j), so the
  gap is a feature of its own (`sinceEvent` with `unit: [days]`); component 0 (`ewma`) is the same either way.
- **What an event is.** An event of a channel is a past row **with a value** for it. A row whose value is missing
  (null / NaN / ±Infinity) is no event of that channel: it adds no weight, it does not count on the `events`
  clock (ages count the channel's valued events), and on `time` it does not move the read position — the newest
  past event is the newest *valued* one, so a run of missing rows after the last value never enters a component
  (a cancelled entry with no result leaves the entity's components where its last result left them). Under
  `legendre` the same rule sets the span's origin: it is the oldest row of the window **with a value**, so leading
  missing rows do not stretch u. The channels
  of one block are folded from the same rows, so a channel with a value on a row moves while one without does not —
  the `timeAugment` channel is the constant 1, which every row has, so that one channel still counts every row of
  the window (its ages and its read position are its own, not the value channels').
  The `events` clock of the other summaries is counted the same way but over their own events: the log-signature's
  time channel is the ordinal among the **complete points** (every channel present), and `trend` orders the present
  values among its last `k` rows.
- **Reading the components.** Component 0 is the (decay-weighted) mean. The higher Laguerre components weigh
  recent and older events with opposite signs (`L_1 = 1 − u`): a trend of the value against its age. The Fourier
  components pick up periodicity at `period`, `period / 2`, …; the Legendre ones the shape of the path over the
  window (level, slope, curvature, …). The `time` channel's components describe *when* the events happened
  (its component 0 is always 1 and is not emitted). It reads no field, but it summarises the same window as the
  block's value channels: when a channel is an outcome whose window is shifted, the `time` channel takes the
  latest channel's shift too (`sequence.lift.align` when the channels differ). Inside that window it counts every
  row (see *What an event is*), where a value channel counts only the rows carrying its value.
- **Cost.** Every measure is a running state: `exponential` and `fourier` are exact under any spacing and evict
  under `maxAge` in O(1) per row; `legendre` rescales with the window's span, so it runs on a running state without
  `maxAge` and re-reads the window under one. None of them keeps the key's history without a window (no
  `sequence.window.unbounded` hint, `ewma` included) — except under a `filter` without `maxAge`, as for any op.
- Availability, windows (`maxEvents` / `maxAge` / `filter`), the window shift of an outcome channel and the
  naming prefix `{block}_{window}_{channel}` are those of the ops.
- **Log-signatures (`family: bilinear`).** Instead of one summary per channel, `bilinear` summarises the *joint*
  path the events trace through all the channels:

  ```yaml
  summarize:
    dynamics: {family: bilinear, type: logsignature, depth: 3, decayBy: time}   # depth 1..4 (default 2)
  ```

  The path is piecewise linear through the events' points (an event contributes when every channel is present;
  `timeAugment` adds the event's time — days on `time`, its ordinal among the complete points on `events`, ticks on
  a calendar — as the last channel; on `events` the time channel's own increment is the number of points minus one
  and the areas with it order the other channels' increments by point count, so use `decayBy: time` when the
  timing of the events matters). Its truncated log-signature is emitted in the Lyndon basis, one column per word:
  `{block}_{window}_logsig_{word}`, the channels lettered `a, b, c, …` in lift order (info
  `sequence.dynamics.logsignature` prints the legend). Words of one letter are the channels' total increments over the
  window, `ab` the Lévy area between channels a and b (signed: which moved first), longer words the higher-order
  interactions. Fewer than two points read null. The state is folded once per event on an unbounded window; a
  `maxAge` / `maxEvents` window re-reads its events (the oldest point cannot be removed from a signature without the
  one after it). One channel alone is only its increment (`sequence.dynamics.channels`), at most 26 channels.
- **Compress (`compress: {svd: {...}}`).** The component columns of the block (every window) feed an svd block
  `{block}_svd` — `rank`, `center`, `standardize`, `outputs` and its own `fit` (static by default, `mode: forward` to
  walk forward) as for `type: svd`, and no other key — whose scores `{block}_svd_<k>` are emitted instead of the
  components; `keep: true` emits the components too.
- **Diagnostics**: a block uses either `ops` or `lift` + `summarize` (`sequence.form`); `summarize` needs
  `dynamics` (`sequence.summarize`) with `family: lti | bilinear` (`sequence.dynamics.family`) — lti a `measure`
  (`sequence.dynamics.measure`), bilinear `type: logsignature` (`sequence.dynamics.type`) and a `depth`
  (`sequence.dynamics.depth`); `sequence.dynamics.order` / `.halflife` / `.period` / `.parameter` (a parameter of
  the other family included) check the parameters; channels must be numeric (`sequence.lift.type`); a block emitting
  more than 64 component columns is `sequence.dynamics.size`; a malformed `compress` is `sequence.compress`.
- `trend` (an op) is the same arithmetic as `regression`: the beta of the present values among the last `k` rows on
  their order (a missing row shortens the fit; it neither counts as a position nor extends the tail).

### Availability check

For each column the module derives `availableAt` from its inputs (max over inputs; sequence / population
columns add the constraint that a past row at t' contributes only when
`availableAt(t') + ingestionLag ≤ predictAt(t)`):

- **staticSafe** — provable at assembly.
- **windowShift** — the history window's near edge is moved back by `δ' − (predictAt − event_time)`; e.g.
  an outcome settled 30 minutes after the event and ingested within 6 days is only visible 6 days 30 minutes
  (+ the predictAt offset) later. This is what makes training features reproducible at serving time.
- **violation** — an emitted column would use information available after `predictAt`: assembly fails.
  Such a column may still exist as an intermediate consumed by a sequence feature (its past values are fine).
- **label** — post-event by construction (a `direction: future` block) or by declaration (`output.roles.label`):
  emitted as a label, never a feature (see "Labels over the future" below).

### Output contract (roles, include, manifest)

The output table is the shared input of a training job, a screening step and an evaluation step. Three
`output` parameters make its contract explicit instead of leaving it to each consumer:

```yaml
output:
  prefix: f_
  passThrough: keys
  roles:
    group: session          # a context name (its keys are recorded) or an input field
    time: session_time      # ordering for time-series splits
    entity: seller_id       # join key of predictions
    label: sold             # the outcome the consumer derives its target from
    baseline: market        # a baseline name or an output column
  include: gs://bucket/screen/${args.version}/passed.json   # optional projection
  manifest: gs://bucket/features/${args.version}/manifest.json
```

- **roles** name what a consumer must not treat as a feature. Every role must resolve (an input field,
  a context / entity for `group` / `entity`, a baseline for `baseline`; `output.roles.unresolved`
  otherwise). An input field with a role is passed through whatever `passThrough` says. A `baseline`
  role naming a baseline that is not emitted is reported (`output.roles.baseline.notEmitted`): give it
  `baselines[].emit` (a baseline over an outcome is then post-event by declaration — status `label`, never a
  feature — like a label or the training weight).
- **include** is the projection: only the listed columns (canonical or output names; a `<name>_isnull`
  entry keeps its base column) are emitted, plus the pass-through fields and the role columns. Names matching no column are a
  warning (`output.include.unknown`) — the list may come from another plan version. An empty list is an error
  (`output.include.empty`): the table would carry no feature column (a screening step that passed nothing). `include` and
  `exclude` are not combined: when `include` is declared, `exclude` is ignored (`output.include.exclude`).
  An `exclude` pattern that selects no emitted column is a warning (`output.exclude.unmatched`) — the
  patterns are exact names, `<block>.*` or selectors, so `dm.*__distribution` matches nothing while
  `dm.*` or the full column name does.
  A projection that leaves no feature column at all — `include` selecting none of the expanded columns, or `exclude`
  dropping every one — is an error (`output.empty`): the output would be the input rows alone.
  A URI is read at assembly and its content hash recorded, so a file that changes later is still traceable.
  Several files combine as `include: {from: [gs://.../passed_decision.json, gs://.../passed_final.json], mode: union}`
  — `union` (the default) keeps every name of any file in first-appearance order, `intersection` the first
  file's names present in all of them; the manifest's `include.source` reads `union(uri, uri)` and its
  `hash` is that of the combined list. Each `from` entry must name a readable file (URI / path): one that
  cannot be read fails assembly rather than joining the list as a name. The screens against several references, or with several conditioning
  sets, close the loop through one projection this way.
  A column a role names (a baseline's `emit` copy, a label derived as a column) is emitted whether or not
  the list contains it — a pass list never names role columns, they were never candidates — and the plan
  report says which were kept (`output.include.role`). `exclude` follows the same rule (`output.exclude.role`:
  a market baseline's `emit` copy survives `derivedFrom:market`). A column kept only as a role gets no
  `<name>_isnull` indicator under `nullPolicy: indicator` — the flag would be a feature column the
  projection never admitted.
- **manifest** writes `manifest.json` at assembly (a dry run writes it too, but not one that the agent
  of the Pipeline Builder makes): `planHash`, **`outputHash`**
  (plan hash + emitted names + roles + include content — the identity of the output table, since a
  projection does not change the plan hash), `roles` (with the resolved column / keys), `include` (source,
  hash, listed and unknown names), `fields` (pass-through input fields with `scope: input`, source / kind /
  `derivedFrom` / availability / evidence and their role), `columns` (every emitted column: type, `categorical`, scope, block, operator,
  availableAt / computeAt / status, placement, lineage — `derivedFrom`, `sources`, `evidence`, inputs),
  `artifacts` (fitted blocks → artifact path) and the full `plan` report. A batch run also writes
  `manifest.run.json` next to it at finalize with what only execution knows: the output row count and the
  observedAt audit results.

`include` and `manifest` are outside the plan hash (artifacts stay valid across projections);
`roles` and the projection are inside `outputHash`.

The output schema carries the same lineage as field options, so a direct downstream (the `screen`
transform, a `select`) can read it without the manifest: every emitted column its `feature.scope` /
`feature.block` / `feature.derivedFrom` / `feature.evidence` / …, every pass-through input field
`feature.scope = input`, `feature.kind`, `feature.derivedFrom` (its kind, plus the lineage the field
already carried when it came from another feature transform), `feature.sources`, `feature.availableAt`,
`feature.evidence`, and a role's field or column `feature.role`. A consumer's `derivedFrom:market` or
`scope:input` selector therefore drops a passed-through market input the same way it drops a column
derived from one, and a `screen` directly downstream takes its `group` / `label` / `baseline` / `weight` /
`time.field` defaults from `feature.role` as it would from the manifest's `roles`. When several fields carry one
role (the columns of a `direction: future` block are all labels, below), the schema cannot tell which one is
declared: the role is then taken from the manifest, or the consumer names it itself.

### Labels over the future (`direction: future`)

A sequence block with `direction: future` reads, for every row, the entity's **strictly-future** window
`(t, t + maxAge]` instead of its past — the forward-looking labels of a time-series task, computed by the same
engine that computes the features, with the same keys and the same row identity:

```yaml
- name: next
  scope: sequence
  entity: seller
  direction: future
  windows: [{maxAge: P20D}]                               # the label horizon (required)
  ops:
    - {type: aggregate, field: final_price, funcs: [count, mean, last]}
    - {type: lag, field: start_price, k: 1}                 # next_20d_start_price_lead1: the next event's value
    - {type: barrier, field: start_price, up: 0.1, down: -0.05}   # first barrier touched
    - {type: sinceEvent, predicate: "sold = 1", unit: [days]}      # next_20d_until_days
- name: ret
  scope: row
  expr: "next_20d_start_price_lead1 / start_price - 1"
output:
  roles: {label: ret}
```

- **They are labels, never features.** Every column of the block gets the status `label` (the role `label` stays
  with the one column `output.roles.label` names, so a downstream screen / evaluation defaults to it):
  it is emitted (whatever `include` / `exclude` say), has no `_isnull` companion under `nullPolicy: indicator`,
  and its `availableAt` is the horizon plus the availability of what it reads (`final_price`, known 6 days after
  its own event, gives `event_time + P20D + P6DT30M`) — so any *feature* referencing it (a row expression, a
  context op, another sequence block) is an `availability.violation`. A column derived from labels is a label only
  when `output.roles.label` names it (`ret` above); `output.roles.label` names the one label consumers default to.
  An encoding whose *target* is a label is fine: the past labels become visible once their horizon has passed.
- **Window.** `maxAge` is required (`sequence.direction.maxAge`) and may combine with `maxEvents` (the next n
  events) and `filter`. Rows sharing the row's timestamp are not in its future (as they are not in its past); the
  window is never shifted.
- **Ops read from the row outwards** (`sequence.direction.op` lists them): `aggregate` (every func; `first` is the
  nearest event, `last` the furthest), `lag` — named `lead<k>`, the k-th next event —, `ewma` (weighted by the
  distance ahead), `sinceEvent` — named `until_<unit>`: events / days until the predicate first holds —,
  `countMatch`, `runLength` (the run starting with the next event), `regression` without `lag` or a spread func, and **`barrier`**:
  `1` when the path first moves up by `up` (relative to the current row's own value of the field), `-1` when it first
  moves down by `down`, `0` when it touches neither within the window, null without a future value or a current
  value (`up` > 0 and / or `down` < 0, `sequence.barrier.levels`; future windows only, `sequence.barrier.direction`).
  `delta`, `trend`, `fracdiff`, a lagged `regression` and the `regression` spread funcs (`residual` / `residualZ` /
  `ar1` / `halfLife` / `adf`) read the window in one direction and are rejected, as is the
  general form (`lift` + `summarize`), which reads the past window only.
- **Engine.** The block runs in a keyed stage of its own (`future` in the plan report), replaying each key's rows
  latest first: one more GroupByKey, in the same wave as the past stages it does not depend on.
- **Overlapping labels and uniqueness weights.** Labels of neighbouring rows describe overlapping periods, so they
  are not independent samples. The number of the entity's rows whose `h`-window overlaps a row's is a past and a
  future `COUNT(1)` over `maxAge: h`; its inverse is a training weight, declared as `output.roles.weight` — a weight
  derived from labels is post-event too, and is emitted like a label (status `label`, never a feature):

  ```yaml
  - {name: before, scope: sequence, entity: seller, windows: [{maxAge: P20D}], ops: [{type: aggregate, funcs: [count]}]}
  - {name: after, scope: sequence, entity: seller, direction: future, windows: [{maxAge: P20D}], ops: [{type: aggregate, funcs: [count]}]}
  - {name: uniqueness, scope: row, expr: "1 / (1 + before_20d_count + after_20d_count)"}
  output:
    roles: {label: ret, weight: uniqueness}
  ```

  Rows sharing the row's timestamp are counted by neither window. The matching cross-validation leaves out the same
  neighbours: a time fold with `purge` = the horizon (above).

### observedAt audit (declaration vs. data)

`availableAt` is a declaration the data may violate: a "t-10 price" column whose rows were actually
observed after `event_time - PT10M` leaks whatever happened in between, and no static check can see
it. For every input field whose contract names an `observedAtField`, the engine compares that column
with the declared availability on every row:

- **late** — `observedAt > event_time + availableAt` (the declaration is wrong for this row); for a
  dynamic declaration (`atRowCreation`) the deadline is `predictAt`.
- **afterPredictAt** — `observedAt > predictAt`: the value would not have existed when the prediction
  was made. This is the leak.
- **missing** — the field has a value but no observation time.

Counts are Beam metrics (`feature/observedAt_<field>_late|afterPredictAt|missing`, visible in the job
UI), the plan report lists the audited fields (`-- observedAt audit`), and with `output.manifest` the
run manifest holds per field the counts plus the deciles of `predictAt − observedAt` in seconds
(`leadSecondsDeciles`: `[min, p10, …, p90, max]`; negative = observed after predictAt). A declared
`observedAtField` that is not in the input relation is a warning (`sources.observedAt.missingInput`) —
pass the observation-time column through from upstream to make the claim auditable. `audit.observedAt:
fail` routes late rows to the failure output (fatal under `failFast`), which turns the audit into a
guard for a serving pipeline.

## Validating without running (validate --expand)

The same compiler is exposed without a pipeline run:

- REST: `POST /api/feature` with either `{parameters: {...}, inputSchema?: {fields: [...]}, args?: {...}}` or
  a whole pipeline config (the first `module: feature` step, or the one named by `name`). The response
  holds `ok`, `plan` (columns with availability / status / lineage, stages, diagnostics), `engineErrors`
  and a human-readable `describe` report.
- MCP tool `validate-feature` (arguments `config` or `parameters`, optional `name`, `inputSchema`, `args`,
  `streaming`, `format: text`).
- Pipeline Builder agent tool `validateFeature`.
- MCP tool `run-pipeline` with `dryRun: true`: assembles the whole config in the server and returns, besides
  every step's resolved schema, `featurePlans` — this report compiled against the real input schemas.
  From there `launch-pipeline` submits the config to Dataflow / a Cloud Run Job and `get-job` /
  `get-job-logs` / `list-job-errors` follow it, so the validate → dry run → launch → inspect loop closes over MCP
  (the Pipeline Builder agent has the same tools: `run`, `launchPipeline`, `getJob`, `getJobLogs`).
- CLI: `--dryRun=true` together with the usual `--config=...` loads the config and assembles the whole
  pipeline (every module's validation, schema resolution and the feature plan compilation against the real
  input schema) without running it. The feature plan report is printed to stdout; an invalid spec exits
  with the compile errors. Works with any runner build (e.g. the `direct` image in
  [Run Pipeline locally](../../exec/README.md#run-pipeline-locally-directrunner)).

The report (the `describe` text and the `plan.audit` array) also contains **hot-key audit queries**: for every
distinct key set of the keyed stages (context / sequence / population / groupBy) an SQL that lists the top
keys by row count, and a plain row count for a global (single key) level:

```sql
SELECT seller_id, COUNT(1) AS row_count FROM {input} WHERE seller_id IS NOT NULL
GROUP BY seller_id ORDER BY row_count DESC LIMIT 20
```

Replace `{input}` with the relation that feeds the transform and run it on your warehouse before a large
backfill: the top `row_count` is the number of rows one worker gathers in memory for that stage (see
[Performance and sizing](#performance-and-sizing)). Keys that are intermediate columns (derived by an earlier
stage) are flagged in the query's `note` — evaluate those on the relation as it stands before that stage.

### minInterval audit (declaration vs. data)

`entities[].minInterval` says that two events of an entity are never closer than that. The compiler trusts it:
when the interval is at least the shift an outcome would otherwise impose on a window (its settlement +
ingestion lag past predictAt), the window reads without the shift and its columns are `staticSafe` — with the
declaration as the only guarantee that the outcome of the entity's previous event is known by the time the
next one is predicted. An event that follows its predecessor sooner than declared may read an outcome that
was not yet known: a leak the availability check cannot see, because it never sees the data.

So a declaration that absorbs a shift is reported, not assumed: the plan says which columns rest on it and
the largest shift it absorbed (`-- minInterval audit`, the `entity.minInterval` info, `plan.minIntervalAudit`),
the audit list gains a query over the input that counts the events contradicting it (BigQuery form: the gap
to the entity's previous event by `LAG … OVER (PARTITION BY <keys> ORDER BY <time>)`, counted where it is
positive and below the interval), and the keyed stage that replays the entity counts the same events at run
time as **`feature/minInterval_<entity>_below`** (a Beam counter, in the Dataflow UI with the other
`feature/*` counters). A gap of zero — rows sharing a timestamp, which never see each other — is not a
violation; where several rows share the later timestamp of a short gap the query counts one of them and the
counter counts each. One stage counts each entity, the one keyed by the entity itself where a column of it
rests on the declaration (a window reduced by a filter field is replayed under a finer key, and the counter
then sees the gaps of that sub-key). A declaration shorter than every shift absorbs nothing, changes
nothing, and is not audited.

Any count above zero means the declaration is wrong for this data: declare the interval the data has
(the query's `min_gap_seconds` says what it is) and let the affected windows take their shift, or accept that
those rows read a few outcomes early. The counted rows are not corrected — a row-level fallback to the shift
would make the columns' availability depend on the neighbourhood of each row, which the plan cannot express.

## Performance and sizing

- **Stages are scheduled by key, not by config order.** Every keyed column goes to the earliest stage that
  evaluates its kind under the same key and comes after the stages its dependencies are computed in, so
  two blocks keyed by the same entity share one shuffle even when a block with another key sits between
  them, and sequence and population columns of one key share the same keyed replay (the stage is reported
  as `population` when it holds any population column). Row columns are evaluated as late as possible —
  in the stage of their first consumer, or in the last stage when only the output reads them — so their
  values are not carried through shuffles that do not need them. The hidden statistics of a `fit.mode:
  static` / `fold` block always share one fit stage. The plan report lists the resulting stages
  (`#n kind key=[...] blocks=[...] deps=[...] wave=w`) and the shuffle count (one per keyed stage).
  `deps` are the stages whose keyed / fit columns a stage needs (row columns are followed through to
  their own inputs — a branch would just recompute them) and `wave` is its depth in that dependency DAG:
  the stages of one wave are mutually independent.
- **Waves run in parallel.** The engine evaluates the stages of a wave as parallel branches of the same
  input (row columns the wave's stages share — an outcome expression read by several blocks, say — are
  evaluated on that input first): each branch emits only its own columns keyed by a row id, and the branches are merged back into
  full rows — inside the next stage's GroupByKey when that stage is a single context stage (or the
  `output.groupBy` finalize), otherwise by one row-id GroupByKey per wave. A job therefore pays one
  shuffle barrier per wave (plus the merges) instead of one per keyed stage, and a wave takes as long as
  its slowest branch: `waves=` and `dagShuffles` in the plan report are the depth and the shuffle count of
  this execution (`shuffles` is the linear count). Sizing: the branches of a wave run concurrently, so give
  the job enough workers for their combined work (`numWorkers` at least the number of heavy branches)
  and size `diskSizeGb` for the keys that spill at the same time; a wave of one stage costs nothing extra.
  `engine.parallelWaves: false` restores the linear chain (for an A/B run — the outputs are identical:
  a row that fails in one branch under `failFast: false` is dropped from the output and routed to the
  failure sink, exactly as the linear chain drops it at the failing stage);
  `engine.rowId` names a natural key and drops the Reshuffle that pins random row ids (null key components
  become a deterministic token; rows sharing a row id are rejected as failures, all of them). The field
  names `__rowId` and `__partial` are reserved by the merge — an input field with either name is rejected
  at validation. A row column that
  reads an earlier stage and is only consumed by the output is evaluated in the last keyed stage, which
  then depends on that earlier stage — a wave of its own; put such columns in the block that consumes them
  when that matters. Streaming runs the linear chain. A fused stage keeps one
  history per key, **trimmed per field**: each projected field stays only as far back as the longest window
  of the columns reading it, so fusing blocks does not extend any field's retention — a column that reads
  the whole history of its key (a scan-path window without `maxAge`, reported by the
  `sequence.window.unbounded` hint) keeps only its own inputs for every row, not the other columns' fields.
  The retained **row count** per key is still the longest window among the fused columns: with an unbounded
  column every past row of the key keeps a small entry skeleton (~40 bytes) even after all other fields are
  removed, so size hot keys by row count × the unbounded column's fields (the hint lists them), plus the
  skeleton.
- **Fix the worker pool for a parallel batch run.** Dataflow's default autoscaler sees the fan-out as one
  fused stage and scales the job *down* right as the branches start, so raising `numWorkers` alone does
  nothing: pass `options.dataflow.autoscalingAlgorithm: NONE` with `numWorkers` = `maxNumWorkers` sized
  for wave 1's combined work (see the [Dataflow options](../../options/dataflow.md) page for the
  autoscaler mechanism; on a measured production plan, fixing the pool alone nearly halved the job time
  with identical output).
- **Global and very coarse keys are the remaining critical path.** A keyed stage with no key (a shrinkage
  lattice's global level — the `[]` entry of a `hierarchy` — or the global denominator a `share`
  statistic needs) processes every row
  under one key — one worker thread, however many workers the job has — and once the waves run in parallel
  it is what the job waits for (the `encoding.globalKey` hint marks such stages). Where the statistics are
  encoding sufficient statistics, `fit.mode: forward` / `static` / `fold` computes them as a parallel Combine
  instead — but this is a modeling change, not a drop-in: `forward` reads complete earlier blocks only (leak-free,
  stepwise; the closest to `expanding`), `fold` is out-of-fold over the whole batch (other folds
  include later events), `static` freezes a training period's statistics (and matches how a serving path
  would consume them). The values change, so treat it as a feature-design decision and validate by model
  metrics, not by output diffing.
- Keyed statistics (sequence `aggregate`, population encodings) are evaluated incrementally (O(n) per
  key). A window `filter` of the form `f = $self.f` over a pre-event field is automatically evaluated as
  an **additional partition key**, so hot entities split across workers; rows whose `f` is null bypass
  the stage (their columns are null). Other filters are evaluated per row over the window.
- The rows of each key are sorted by event time inside the stage (in memory up to the spill budget —
  `engine.spill.memoryMB`, by default 16-256 MB derived from the worker heap — and beyond it as sorted chunks
  on the worker's local disk that are merged on read) and replayed as a stream, so a hot key — including a
  shrinkage encoding's global level, which is a single key holding **every** row — is never materialised in
  memory. Keys that fit the budget never touch the disk (only a small sample is encoded to size the buffer).
  What stays in memory per key is the running statistics plus the *projected* history (only the fields the
  windows read) behind the longest window: a `maxAge` window, or any incremental statistic, lets rows be
  dropped once they leave every window, and without `maxAge` the operators that read a fixed tail (`lag` /
  `delta` / `trend` by their `k`, unfiltered `maxEvents` windows) keep only that tail (`ewma` and the path
  summaries are running states and keep none). Only the operators that re-read their window — `runLength` /
  `sinceEvent` / `countMatch`, the series readouts and `first` / `last` of `aggregate`, a lagged `regression` or one of its rank / spread funcs,
  `weightBy` — without `maxAge` or `maxEvents`, and any window with a `filter` but no `maxAge`, read the key's
  full history, and they keep only the fields they read for it (the history is trimmed per field, so the
  other columns' fields still leave with their own windows, though each retained row keeps a ~40-byte entry
  skeleton); the stage logs which columns do at startup — give such windows a `maxAge` to bound them. Local disk of the workers must have room for the keys being sorted concurrently: the chunk
  files of a key are deleted as soon as its replay ends (and the stage's directory when the worker tears the
  stage down), so the disk holds at most one key per concurrent bundle, each up to the key's encoded size
  (`compress: true` trades CPU for a smaller footprint). The spill budget is per key being processed (each
  concurrent bundle owns one), which is why the default divides the heap by the core count. The hot-key
  audit queries in the validate / dry-run report (above) give the per-key row counts to size that against.
  Every spilled key logs `keyed spill sorter Stage<N>_<kind> key=<key>: <chunks> chunk(s) / <MB> MB on disk +
  <rows> rows in memory (~<KB> KB per encoded row); live spill on this worker <MB> MB (peak <MB> MB)` — the peak
  over a job is the worker disk the keyed stages need — and each stage logs once the encoded width of its rows
  from a sample. Columns that read the whole history of a key are reported at compile
  time by the `sequence.window.unbounded` hint (with the fields they keep).
- **What a stage's rows carry.** A key's spill is its row count times the row width, and the rows a keyed
  stage groups carry only the computed columns that stage or a later one still reads (or the output emits):
  a column is dropped from the rows once its last reader has run, and a row column nobody reads (a readout
  of a distribution map, a residual, an `_isnull` flag) is evaluated as soon as the rows carry its inputs,
  never inside a keyed stage. So a `transitionStats` chain that emits only its readouts leaves its
  per-level maps behind right after the wave that completes them; an emitted `distribution` rides to the
  output. The plan report's `-- carry` section lists, per keyed stage, the columns its rows carry in the wave
  engine and in the linear chain (`engine.parallelWaves: false` hosts those row columns in the last stage,
  so a consumed map rides every keyed stage before it), naming the map columns; the `engine.rowWidth` hint
  points at a keyed stage whose rows still carry a map in the engine that will run (the waves, or the chain
  when `parallelWaves` is off or no wave has two stages) — a map over many categories makes a wide row, which
  the audit's row counts do not show. Input fields always ride (`output.passThrough` decides only what is
  emitted). When the last wave folds into the `output.groupBy` finalize, the grouped rows also keep the inputs of
  the row columns that finalize still evaluates.

## Limitations (current engine)

- Batch only for sequence / population features (per-key time-ordered replay). Row / context features also
  run in streaming within the configured window, as a linear chain (the parallel-wave merge is a batch
  GroupByKey).
- Nested encoding targets, the `quantile` / `distribution` stats in
  `fit.mode: static` / `fold` (expanding only) are parsed but rejected. transitionStats is always expanding;
  spectralEmbedding: `fold`, and `cooccur.weighting` other than `ppmi`. Factorization: `variant: bayesian`, `fit.cadence`,
  and `fold: {by: time}`. Discretize: non-static fits (`fit.cadence / window /
  warmStart` are accepted and ignored); quantileTransform, svd and smooth: `fold` (`static` and `forward` are implemented, `fit.cadence /
  warmStart` ignored). Discretize: `method: tree` / `optimal` (supervised). Smooth: `method: isotonic` / `rff`,
  several inputs in one block. Copula: `family: t`, and `fold`. In `shrinkage`,
  `estimator: joint` needs `fit.mode: static` / `fold` / `forward` (rejected under `expanding`), a conjugate
  `family` needs `scale: identity`, a shrunk `distribution` needs a chain lattice and `backoff`, and
  `weights: heldOut` is rejected;
  `parentStatistic: type` falls back to token with a warning. `weights: varianceComponents` estimates the
  per-level pseudo-count from the whole batch (a hyper-parameter, not time-expanding), except in three cases:
  - Under `fit.mode: forward`, it is estimated per time block from the blocks up to that block.
  - Under `fit.fold: {by: time, until: …}`, it is estimated from the training period, the blocks up to `until`.
  - Under `estimator: joint`, it is estimated inside every solve: the whole input, each fold's out-of-fold
    cells, or each forward change point's window.

  The `encoding.shrinkage.weights` info names the case that applies. A level whose between-key variance
  truncates to zero is fully shrunk to its parent (logged at run time).
- `atRowCreation` / `event_date THH:MM` availability needs per-row filtering that is not implemented yet.
- Rows whose key fields contain null bypass keyed evaluation (their keyed features are null).
- DirectRunner (the `direct` image) is unsuited to keyed stages over coarse or global keys — a
  shrinkage lattice's global level, a `share` denominator: its GroupByKey copies each key's buffered
  state per bundle, slowing such stages by orders of magnitude as rows grow. Run those pipelines on
  Dataflow, or locally / on Cloud Run with the `prism` image (Beam's portable local runner), which
  executes them at proper speed.

## Example

```yaml
sources:
  - name: input
    module: bigquery
    timestampAttribute: session_time
    parameters:
      query: "SELECT * FROM `project.dataset.auction_rows`"
transforms:
  - name: features
    module: feature
    inputs: [input]
    parameters:
      sources: gs://my-bucket/feature/sources.yaml
      lineage:
        - {fields: [session_id, seller_id, category, start_price], from: listings}
        - {fields: [sold, final_price], from: auction_results}
      time: {field: session_time, orderTieBreak: [session_id]}
      predictAt: "event_time - PT10M"
      entities:
        - {name: seller, keys: [seller_id]}
      contexts:
        - {name: session, keys: [session_id]}
      features:
        - {name: relative, scope: context, context: session, inputs: [start_price], ops: [rank, zscore]}
        - name: recent
          scope: sequence
          entity: seller
          windows: [{maxEvents: 10}]
          ops:
            - {type: lag, fields: [sold], k: 3}
            - {type: aggregate, field: start_price, funcs: [mean]}
        - name: enc
          scope: population
          type: encoding
          keySets: [{keys: [seller_id]}, {keys: [category]}]
          targets: [{field: sold, stats: [mean]}]
      output:
        prefix: f_
sinks:
  - name: output
    module: bigquery
    inputs: [features]
    parameters:
      table: project.dataset.features
```
