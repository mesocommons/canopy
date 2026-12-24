# GBIF occurrence taxonomy (COL XR)

`--download -d gbif` selects the numbered XR export from `mainIndex.clbDatasetKey` at [GBIF matching metadata](https://api.gbif.org/v2/species/match/metadata?checklistKey=7ddf754f-d193-4cc9-b351-99906754a03b). Neither the GBIF registry nor ChecklistBank's rolling XR ZIP reliably identifies that release. `col.py` continues to select the latest curated Base independently.

The source is `colxr` in storage and state, separate from the numeric `gbif.*` Backbone artifacts. The download is `source/colxr.YYYYMMDD.<dataset-key>.zip`. `--process -d gbif` works offline, validates `metadata.yaml` against the filename, and writes `processed/colxr.YYYYMMDD.parquet`. `state/manifest.json` records the numbered URL and `clb_dataset_key`. A conflicting date or pin must not be silently reused.

- `id_raw` and `parent_raw` are strings. For accepted and provisionally accepted usages the parent is hierarchical. For synonyms, ambiguous synonyms and misapplied usages it is the accepted target. Use `status_raw` to distinguish these cases.
- `name_raw` preserves exact labels. Unranked codes bypass Latin cleanup; do not use molecular identifiers as ordinary scientific-name matches.
- Cross-references are sorted, distinct lists (`wfo_ids`, `inaturalist_ids`, `wikidata_ids`, `fungorum_ids`, `powo_ids`, `ipni_ids`, `tropicos_ids`, `ncbi_ids`, `itis_ids`, `grin_ids`, `iucn_ids`). Do not select arbitrary representatives. GRIN values are source tokens, not Meso URL fragments.
- Shared ColDP helpers supply reference data, vernacular names and distributions. `TaxonProperty.tsv` provides positive evidence only for `herb`, `medicinal`, `edible`, `fruit`, `vegetable`, `psychoactive` and `useful`. A header-only file produces NULLs. Stimulants and vertebrate poison records are not mapped.

Fuse and occurrence ingestion still require migration. Do not substitute XR values for legacy numeric `gbif_id`. `gbif_legacy.py` is historical reference only.
