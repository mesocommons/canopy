# GBIF occurrence taxonomy (COL XR)

`--download -d gbif` selects the numbered XR export from `mainIndex.clbDatasetKey` at [GBIF matching metadata](https://api.gbif.org/v2/species/match/metadata?checklistKey=7ddf754f-d193-4cc9-b351-99906754a03b). Neither the GBIF registry nor ChecklistBank's rolling XR ZIP reliably identifies that release. `col.py` continues to select the latest curated Base independently.

The source is `gbif` in storage, state and fuse. The download is `source/gbif.YYYYMMDD.<dataset-key>.zip`. `--process -d gbif` works offline, validates `metadata.yaml` against the filename, and writes `processed/gbif.YYYYMMDD.parquet`. `state/manifest.json` records the numbered URL and `clb_dataset_key`. A conflicting date or pin must not be silently reused.

- `id_raw`, `parent_raw` and `accepted_raw` are strings. Only accepted and provisionally accepted usages have a hierarchy link in `parent_raw`. Synonyms, ambiguous synonyms and misapplied usages store their target in `accepted_raw` instead.
- `name_raw` preserves exact labels. Unranked codes have NULL `name_clean` to exclude them from scientific-name matches.
- Cross-references are sorted, distinct lists (`wfo_ids`, `inaturalist_ids`, `wikidata_ids`, `fungorum_ids`, `powo_ids`, `ipni_ids`, `tropicos_ids`, `ncbi_ids`, `itis_ids`, `grin_ids`, `iucn_ids`, `plantlist_ids`). Do not select arbitrary representatives. GRIN values are source tokens, not Meso URL fragments.
- `wikidata_id` contains the sole distinct Q-ID in `wikidata_ids`. It is NULL for missing or ambiguous links.
- Shared ColDP helpers supply reference data, vernacular names and distributions. `TaxonProperty.tsv` provides positive evidence only for `herb`, `medicinal`, `edible`, `fruit`, `vegetable`, `psychoactive` and `useful`. A header-only file produces NULLs. Stimulants and vertebrate poison records are not mapped.

Fuse uses string `gbif_id` values from the pinned release. Wikidata P846 identifies the frozen numeric Backbone and cannot supply these IDs. The frozen Backbone runs during normal processing or separately with `--process -d gbiflegacy`. Fuse does not use it as an authority. Do not run occurrence ingestion, geo or publishing until their numeric ID consumers have been migrated.
