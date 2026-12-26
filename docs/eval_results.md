# Mapping evaluation

Command: `.venv/bin/python -m meridian.evaluate`

```
No API key: only the baseline is scored. The fake provider holds
recorded answers, so scoring it would measure nothing.

name-matching baseline
  csv_iso             0/ 8 fields
  csv_reordered       0/ 6 fields
  dune                0/11 fields
  german              0/11 fields
  imperial_hidden     3/ 8 fields
  local_time          2/ 8 fields
  plain_metric       10/10 fields
  short_names         4/ 9 fields
  us_fleet            0/ 9 fields
  zephyr              2/11 fields
  {"formats": 10, "fields_correct": 21, "fields_expected": 91, "accuracy": 0.23076923076923078, "formats_fully_correct": 1, "usable_specs": 1, "spurious_fields": 0} 

```
## How to read this
- **No LLM result is reported.** No API key was available, and the fake provider's recorded answers are not a measurement.
- The ten formats are synthetic, and the same author wrote them and the baseline.
- Three formats are headerless CSV (25 of the 91 fields), where name matching cannot work at all.
- To score Claude, set `MERIDIAN_ANTHROPIC_API_KEY` in `.env` and rerun the command.
