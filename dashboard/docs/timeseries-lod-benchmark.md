# Bukov time-series benchmark

Run the preprocessing script first with a fresh workdir. Then run the comparison from the repository root:

```powershell
python -m dashboard.scripts.benchmark_lod_views `
  dashboard/test_deployment/databuk/config/zf_view.yaml bukov_endpoint /bukov `
  <workdir>/timeseries-overviews/rock_temp.zarr
```

Observed on 2026-12-10, with 72,494 source timestamps and 12 boreholes × 12 depths. Preprocessing took 14.87 s
and wrote eight levels totaling 14,486,346 bytes. The most fragmented line still needed 5,471 rows at the
coarsest level to preserve its gaps.

## First request per case

| Lines | Interval | Full-history reader, ms / raw GETs | Progressive, ms / raw GETs | LOD, ms / raw GETs |
|---:|---|---:|---:|---:|
| 1 | Full Range | 550 / 105 | 586 / 7 | 23 / 0 |
| 1 | Last 30 days | 823 / 105 | 28 / 2 | 16 / 0 |
| 1 | Last 7 days | 557 / 105 | 25 / 1 | 35 / 1 |
| 4 | Full Range | 1,349 / 210 | 381 / 7 | 36 / 0 |
| 4 | Last 30 days | 1,255 / 210 | 54 / 4 | 28 / 0 |
| 4 | Last 7 days | 1,239 / 210 | 52 / 2 | 57 / 2 |

For four Full Range lines, the legacy reader transferred 6,328,094 raw measurement bytes. The progressive
preview transferred 306,196 raw measurement bytes. The LOD reader transferred 44,530 bytes from the local
store, including its chunk index reads, and returned 3,033 rows. Its repeat request took 24 ms with no raw
GETs. The progressive figures measure the first preview, before its background scan. The progressive branch
uses the seven-day reader in its bounded panes. Zooming the progressive Full Range pane itself reuses points.

The chosen lines had no kept readings inside the final month, so that LOD case returned neighboring rows
only. This run measures backend data requests after opening the source coordinates, not browser render time,
interactive latency, or whole-process memory. Each row is a single observation, not a latency guarantee.
