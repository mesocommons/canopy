#
#	Per-source diff between the current release and a chosen baseline release
#	Emits scalar new/changed/deleted counts into manifest.json and a combined
#	diff.json sidecar with capped sample entries. Baseline defaults to previous
#	on-disk release; wrapper can override via --diff-against to point at the
#	currently-published release instead (so staging-candidate diffs compare
#	against production, not another staging candidate).
#

# Load canopy logger for structured stage output
from ..utils.log import mesologger
# Load standard library helpers for filesystem paths
import os
# Load DuckDB for parametric full-outer-join diff queries
import duckdb
# Load canopy release dir constant for release path construction
from .. import RELEASES_DIR
# Load shared storage proxy for local/S3 transparent JSON and parquet IO
from ..utils.s3 import storage
# Load release resolution helpers shared with other stages
from ..utils.filehandlers import get_latest_release, get_previous_release, get_release

# Bibliographic enrichment source has non-unique id_raw so diff is meaningless there
EXCLUDED = {'bhl'}

# Keep one profile map for source-level diff semantics and tracked changed fields
DIFF_PROFILES = {
	# Core plant backbones with author, rank and publication year
	'powo':        {'kind': 'authority', 'cols': ['name_clean','rank_clean','author_raw','year']},
	'wcvp':        {'kind': 'authority', 'cols': ['name_clean','rank_clean','author_raw','year']},
	'wfo':         {'kind': 'authority', 'cols': ['name_clean','rank_clean','author_raw','year']},
	'col':         {'kind': 'authority', 'cols': ['name_clean','rank_clean','author_raw','year']},
	# Registries with author, rank and publication year
	'ipni':        {'kind': 'registry', 'cols': ['name_clean','rank_clean','author_raw','year']},
	'fungorum':    {'kind': 'registry', 'cols': ['name_clean','rank_clean','author_raw','year']},
	'mycobank':    {'kind': 'registry', 'cols': ['name_clean','rank_clean','author_raw','year']},
	# Cross-kingdom backbone with publication year
	'gbif':        {'kind': 'authority', 'cols': ['name_clean','rank_clean','author_raw','year']},
	# NCBI currently carries author but no publication year
	'ncbi':        {'kind': 'registry', 'cols': ['name_clean','rank_clean','author_raw']},
	# Tropicos now carries rank_clean in processed output
	'tropicos':    {'kind': 'registry', 'cols': ['name_clean','rank_clean','author_raw','year']},
	# IUCN conservation status flips are high-signal change events
	'iucn':        {'kind': 'authority', 'cols': ['name_clean','rank_clean','author_raw','iucn_status']},
	# iNat carries authority + cleaned names/ranks only (no year)
	'inaturalist': {'kind': 'authority', 'cols': ['name_clean','rank_clean']},
	# Wikidata tracks cross-reference flips, flags and publication year
	'wikidata':    {'kind': 'registry', 'cols': ['name_clean','rank_clean','year','ipni_id','powo_id','wfo_id','col_id','gbif_id','ncbi_id','iucn_id','edible','toxic','medicinal']},
}

# Keep one explicit profile for fused meso accepted-taxa diff reporting
# Join key is accepted-name consensus only so id_meso re-identification does not churn counts
MESO_DIFF_PROFILE = {
	# Use authority scope so shared diff path applies accepted-only semantics
	'kind': 'authority',
	# Match rows by consensus accepted name only
	'id_col': 'name_consensus',
	# Render consensus accepted name in sidecar entries
	'name_col': 'name_consensus',
	# Render consensus rank in sidecar entries
	'rank_col': 'rank_consensus',
	# Track canonical meso ids for stable staff-dashboard redirects
	'meso_id_col': 'id_meso',
	# Track only agreed meso change fields from consensus output
	'cols': ['author_consensus', 'year_consensus', 'parent_consensus', 'iucn_status'],
	# Prefilter both releases to accepted scope before joining by name
	'prefilter_scope': True,
}

# Cap sample entry count per category to keep sidecar lean even on wide churn
SAMPLE_CAP = 2000
# Relative delta ratio that marks a source as suspicious (broken upstream dump)
SUSPICIOUS_RATIO = 0.10
# Tighter sample cap applied to suspicious-flagged sources
SUSPICIOUS_SAMPLE_CAP = 200

# Entry point called from run.py when --diff flag is active or during full default flow
def run(release=None, diff_against=None):
	# Announce start so long canopy runs have a visible stage marker
	mesologger.info(f"############### Producing Release Diff ###############")
	# Fall back to latest on-disk release when caller did not provide one
	if not release: release = get_latest_release()
	# Abort when no release is available at all
	if not release:
		mesologger.warning("No release found on disk, skipping diff stage")
		return
	# Extract current release version for downstream path construction
	version = release.get('version')
	# Resolve baseline release honoring explicit --diff-against override when valid
	previous = _resolve_baseline(version, diff_against)
	# Resolve canopy release dir for writing diff.json and reading per-source parquets
	release_dir = os.path.join(RELEASES_DIR, version)
	# Use read_json to load the freshly-written manifest so we can inject diff blocks
	manifest_path = os.path.join(release_dir, 'manifest.json')
	# Read current manifest from active storage backend
	manifest = storage.read_json(manifest_path)
	# Open in-memory DuckDB connection for parametric diff queries
	with duckdb.connect(':memory:') as db:
		# Configure DuckDB S3 settings when release artifacts live in object storage
		if storage.is_s3(): storage.configure_duckdb(db)
		# Accumulate per-source sidecar payloads keyed by source name
		sidecar_sources = {}
		# Iterate through manifest source entries in stable order
		for name, source in manifest.get('sources', {}).items():
			# Skip bibliographic source since its id_raw is non-unique
			if name in EXCLUDED: continue
			# Resolve explicit profile for source-level diff semantics
			profile = DIFF_PROFILES.get(name)
			# Skip unknown sources explicitly so new feeds require profile declaration
			if not profile:
				mesologger.info(f"[diff] {name} skipped no_diff_profile")
				continue
			# Resolve current parquet path from manifest
			cur_parquet = source.get('latest_processed')
			# Skip sources without a processed artifact so we do not invent diffs
			if not cur_parquet:
				mesologger.info(f"[diff] {name} skipped no_processed_artifact")
				continue
			# Build absolute current parquet path inside release dir
			cur_path = os.path.join(release_dir, cur_parquet)
			# Resolve previous parquet path from baseline manifest when it exists
			prev_parquet, prev_path = _resolve_prev_parquet(previous, name)
			# Build per-source diff block and sidecar entries through one shared profile path
			diff_block, sidecar = _diff_profile(db, profile, cur_path, cur_parquet, prev_path, prev_parquet)
			# Attach scalar diff block to source entry in manifest
			source['diff'] = diff_block
			# Preserve per-source sample arrays for combined sidecar write
			sidecar_sources[name] = sidecar
			# Emit grep-friendly summary log for operator triage
			_log_source_summary(name, diff_block)
		# Resolve current and previous fused meso parquet paths for dataset-level diff
		cur_meso_parquet = f"{version}.parquet"
		cur_meso_path = os.path.join(release_dir, cur_meso_parquet)
		prev_version = previous.get('version') if previous else None
		prev_meso_parquet = f"{prev_version}.parquet" if prev_version else None
		prev_meso_path = os.path.join(RELEASES_DIR, prev_version, prev_meso_parquet) if prev_version else None
		# Build meso accepted-scope diff and append it into sidecar sources
		meso_block, meso_sidecar = _diff_profile(db, MESO_DIFF_PROFILE, cur_meso_path, cur_meso_parquet, prev_meso_path, prev_meso_parquet)
		sidecar_sources['meso'] = meso_sidecar
		# Emit grep-friendly summary log for meso-level dataset diff
		_log_source_summary('meso', meso_block)
		# Build combined sidecar payload with versioning metadata for consumers
		sidecar_payload = {
			'schema': 1,
			'from_version': previous.get('version') if previous else None,
			'to_version':   version,
			'sources':      sidecar_sources,
		}
		# Canonical sidecar filename embeds release version so one file per release
		sidecar_name = f'diff.{version}.json'
		# Write combined sidecar into canopy release dir for distill pickup
		storage.write_json(os.path.join(release_dir, sidecar_name), sidecar_payload)
		mesologger.info(f"Wrote diff sidecar {sidecar_name}")
	# Inject top-level meso diff summary and sidecar pointer
	meso_block['sidecar'] = sidecar_name
	manifest['diff'] = meso_block
	# Write manifest back with injected diff blocks and filename
	storage.write_json(manifest_path, manifest)
	mesologger.info(f"Updated {manifest_path} with per-source diff blocks and meso diff summary")

# Resolve baseline release honoring explicit override with graceful fallback to on-disk previous
def _resolve_baseline(current_version, diff_against):
	# Honor explicit --diff-against when caller provided one
	if diff_against:
		# Try loading the named baseline from canopy release dir
		previous = get_release(diff_against)
		# Return immediately when explicit baseline resolves cleanly
		if previous: return previous
		# Warn and fall back so operators know the diff is not against the requested baseline
		mesologger.warning(f"Requested baseline {diff_against} not found on disk, falling back to previous on-disk release")
	# Fall back to most recent predecessor for standalone runs and missing explicit baselines
	return get_previous_release(current_version)

# Resolve previous parquet path and filename for one source from baseline manifest
def _resolve_prev_parquet(previous, name):
	# Return a None pair when no baseline is available at all
	if not previous: return None, None
	# Look up matching source entry in baseline manifest
	prev_source = previous.get('sources', {}).get(name, {})
	# Extract previous processed filename to detect unchanged-file case
	prev_parquet = prev_source.get('latest_processed')
	# Return a None pair when baseline lacks processed artifact for this source
	if not prev_parquet: return None, None
	# Build absolute previous parquet path inside baseline release dir
	prev_path = os.path.join(RELEASES_DIR, previous.get('version'), prev_parquet)
	# Return both filename and absolute path for diff query consumption
	return prev_parquet, prev_path

# Dispatch one configured profile to first-release, unchanged-file, or full-diff code paths
def _diff_profile(db, profile, cur_path, cur_parquet, prev_path, prev_parquet):
	# Resolve kind from profile (authority or registry)
	kind = profile['kind']
	# Resolve optional id/name/rank overrides with source defaults
	id_col = profile.get('id_col', 'id_raw')
	name_col = profile.get('name_col', 'name_clean')
	rank_col = profile.get('rank_col', 'rank_clean')
	# Resolve optional canonical meso id column for linkable sidecar entries
	meso_id_col = profile.get('meso_id_col')
	# Resolve tracked column list from profile
	cols = profile.get('cols', [])
	# Resolve optional mode that prefilters scope before joining
	prefilter_scope = bool(profile.get('prefilter_scope', False))
	# First-release path when no baseline or predecessor parquet is missing
	if not prev_path or not storage.exists(prev_path): return _diff_first_release(db, kind, cur_path, id_col=id_col, name_col=name_col, rank_col=rank_col, meso_id_col=meso_id_col)
	# Unchanged-file shortcut when baseline and current processed artifact filenames match
	if cur_parquet == prev_parquet: return _diff_unchanged(kind, prev_parquet)
	# Full diff path runs parametric FOJ query across both parquets
	return _diff_full(db, kind, cur_path, prev_path, prev_parquet, id_col=id_col, name_col=name_col, rank_col=rank_col, cols=cols, prefilter_scope=prefilter_scope, meso_id_col=meso_id_col)

# Emit zero-counts block when source parquet is identical between releases
def _diff_unchanged(kind, prev_parquet):
	# Scalar block describes the skipped state without inventing scope numbers
	diff_block = {
		'from':       prev_parquet,
		'kind':       kind,
		'note':       'source file unchanged',
		'counts':     {'new': 0, 'changed': 0, 'deleted': 0},
		'scope':      {'prev': 0, 'cur': 0},
		'suspicious': False,
		'truncated':  False,
	}
	# Sidecar carries empty arrays so consumer code paths remain uniform
	sidecar = {'new': [], 'changed': [], 'deleted': []}
	# Return tuple matching the _diff_full contract
	return diff_block, sidecar

# Emit all-new diff when no baseline release exists for this profile
def _diff_first_release(db, kind, cur_path, id_col='id_raw', name_col='name_clean', rank_col='rank_clean', meso_id_col=None):
	# Build scope expression for first-release counting under the source's kind
	scope_expr = 'accepted' if kind == 'authority' else 'TRUE'
	# Resolve backend-aware parquet URL for DuckDB (local path or s3:// URL)
	cur_parquet_url = _duck_path(cur_path)
	# Count accepted/present rows in current parquet for scope metadata
	cur_count = db.execute(f"""
		SELECT COUNT(*) FROM read_parquet($cur) WHERE COALESCE({scope_expr}, FALSE)
	""", {'cur': cur_parquet_url}).fetchone()[0]
	# Respect sample cap so a 1.78M-row first IPNI release does not produce a 140 MB sidecar
	cap = SAMPLE_CAP
	# Collect capped sample entries mirroring the full-diff entry shape
	samples = _collect_first_release_samples(db, cur_path, cap, scope_expr, id_col=id_col, name_col=name_col, rank_col=rank_col, meso_id_col=meso_id_col)
	# Flag truncation when current scope exceeds sample cap
	truncated = cur_count > cap
	# Build scalar block with first-release semantics
	diff_block = {
		'from':       None,
		'kind':       kind,
		'counts':     {'new': cur_count, 'changed': 0, 'deleted': 0},
		'scope':      {'prev': 0, 'cur': cur_count},
		'suspicious': False,
		'truncated':  truncated,
	}
	# Sidecar carries new entries only since there is nothing to compare against
	sidecar = {'new': samples, 'changed': [], 'deleted': []}
	# Return tuple matching the _diff_full contract
	return diff_block, sidecar

# Run the parametric full-outer-join diff query for one profile
def _diff_full(db, kind, cur_path, prev_path, prev_parquet, id_col='id_raw', name_col='name_clean', rank_col='rank_clean', cols=None, prefilter_scope=False, meso_id_col=None):
	# Resolve scope expression once so it participates in both CTEs and samples
	scope_expr = 'accepted' if kind == 'authority' else 'TRUE'
	# Resolve scope WHERE predicate once so null acceptance is treated as false
	scope_where = f"COALESCE({scope_expr}, FALSE)"
	# Resolve tracked content columns from explicit profile list
	tracked_cols = cols if cols is not None else []
	# Keep only tracked columns that exist on both current and previous parquets
	tracked_cols = _common_columns(db, cur_path, prev_path, tracked_cols)
	# Resolve backend-aware parquet URLs for DuckDB reads (local path or s3:// URL)
	cur_parquet_url = _duck_path(cur_path)
	prev_parquet_url = _duck_path(prev_path)
	# Build id/name/rank projections with type-safe string coercion
	id_expr = f"{id_col}::VARCHAR"
	name_expr = f"{name_col}" if _column_exists(db, cur_path, name_col) and _column_exists(db, prev_path, name_col) else 'NULL::VARCHAR'
	rank_expr = f"{rank_col}" if _column_exists(db, cur_path, rank_col) and _column_exists(db, prev_path, rank_col) else 'NULL::VARCHAR'
	# Build optional canonical meso id projection for stable UI redirects
	meso_expr = f"{meso_id_col}::VARCHAR" if meso_id_col and _column_exists(db, cur_path, meso_id_col) and _column_exists(db, prev_path, meso_id_col) else 'NULL::VARCHAR'
	# Build per-column DISTINCT FROM expressions for "changed" detection
	distinct_exprs = [f"c.{col} IS DISTINCT FROM p.{col}" for col in tracked_cols]
	# Combine DISTINCT FROM expressions into one OR chain
	changed_expr = ' OR '.join(distinct_exprs) if distinct_exprs else 'FALSE'
	# Build per-column fields array expressions for the sidecar changed entries
	field_cases = []
	# One CASE per tracked column to populate the fields list conditionally
	for col in tracked_cols:
		field_cases.append(f"CASE WHEN c.{col} IS DISTINCT FROM p.{col} THEN '{col}' END")
	# Combine into a list-building expression that drops NULLs
	fields_expr = f"list_filter([{', '.join(field_cases)}], lambda x: x IS NOT NULL)" if field_cases else "[]"
	# Add stable context columns to rekey matching when sources expose them
	rekey_context_cols = [col for col in _common_columns(db, cur_path, prev_path, ['parent_raw', 'status_clean']) if col not in tracked_cols]
	# Match source-id rekeys on tracked diff fields plus stable context so hidden parent/status flips are not collapsed
	rekey_cols = tracked_cols + rekey_context_cols
	# Project tracked and rekey-context columns into one joined table for downstream tagging
	tracked_select = ', ' + ', '.join(rekey_cols) if rekey_cols else ''
	# !!! REMOVE ONCE FIRST NEW COL BASED GBIF IS PUBLISHED !!!
	# Compare numeric Backbone IDs with XR text IDs until the published baseline uses XR
	if prev_parquet.startswith('gbif.'): tracked_select = tracked_select.replace('parent_raw', 'parent_raw::VARCHAR AS parent_raw')
	if prev_parquet.startswith('wikidata.'): tracked_select = tracked_select.replace('gbif_id', 'gbif_id::VARCHAR AS gbif_id')
	# Enable generic source-id rekey detection only for source diffs keyed by id_raw
	rekey_enabled = id_col == 'id_raw' and not prefilter_scope and bool(rekey_cols)
	# Build equality predicates for matching new/deleted rows whose content did not change
	rekey_join = ' AND '.join([f"n.{col} IS NOT DISTINCT FROM d.{col}" for col in rekey_cols]) if rekey_enabled else 'FALSE'
	# Build partition keys for uniqueness guards on candidate rekey signatures
	rekey_partition = ', '.join(rekey_cols) if rekey_enabled else 'id_key'
	# Build CTE WHERE clauses so meso can prefilter accepted rows before joining
	c_where = f"WHERE {scope_where}" if prefilter_scope else ''
	p_where = f"WHERE {scope_where}" if prefilter_scope else ''
	# Build acceptance expression per CTE row
	acc_expr = 'TRUE' if prefilter_scope else scope_where
	# Build category case line for added rows under selected mode
	new_case = "WHEN p.id_key IS NULL THEN 'new'" if prefilter_scope else "WHEN (p.id_key IS NULL OR NOT p.acc) AND c.acc THEN 'new'"
	# Build category case line for deleted rows under selected mode
	deleted_case = "WHEN c.id_key IS NULL THEN 'deleted'" if prefilter_scope else "WHEN p.acc AND (c.id_key IS NULL OR NOT c.acc) THEN 'deleted'"
	# Build category case line for changed rows under selected mode
	changed_case = f"WHEN p.id_key IS NOT NULL AND c.id_key IS NOT NULL AND ({changed_expr}) THEN 'changed'" if prefilter_scope else f"WHEN p.acc AND c.acc AND ({changed_expr}) THEN 'changed'"
	# Build fields CASE expression under selected mode
	fields_case = f"CASE WHEN p.id_key IS NOT NULL AND c.id_key IS NOT NULL AND ({changed_expr}) THEN {fields_expr} ELSE [] END" if prefilter_scope else f"CASE WHEN p.acc AND c.acc AND ({changed_expr}) THEN {fields_expr} ELSE [] END"
	# Build the parametric FOJ query that tags each row new/changed/deleted in one pass
	query = f"""
		WITH c AS (
			SELECT {id_expr} AS id_key, {acc_expr} AS acc,
				   {name_expr} AS name_value, {rank_expr} AS rank_value, {meso_expr} AS meso_id_value{tracked_select}
			FROM read_parquet($cur)
			{c_where}
		),
		p AS (
			SELECT {id_expr} AS id_key, {acc_expr} AS acc,
				   {name_expr} AS name_value, {rank_expr} AS rank_value, {meso_expr} AS meso_id_value{tracked_select}
			FROM read_parquet($prev)
			{p_where}
		),
		new_candidates AS (
			SELECT c.*
			FROM c LEFT JOIN p USING (id_key)
			WHERE {'(p.id_key IS NULL OR NOT p.acc) AND c.acc' if rekey_enabled else 'FALSE'}
		),
		deleted_candidates AS (
			SELECT p.*
			FROM p LEFT JOIN c USING (id_key)
			WHERE {'p.acc AND (c.id_key IS NULL OR NOT c.acc)' if rekey_enabled else 'FALSE'}
		),
		unique_new AS (
			SELECT *
			FROM new_candidates
			QUALIFY COUNT(*) OVER (PARTITION BY {rekey_partition}) = 1
		),
		unique_deleted AS (
			SELECT *
			FROM deleted_candidates
			QUALIFY COUNT(*) OVER (PARTITION BY {rekey_partition}) = 1
		),
		rekeys AS (
			SELECT n.id_key AS id,
				d.id_key AS old_id,
				n.name_value AS name,
				n.rank_value AS rank,
				n.meso_id_value AS meso_id,
				['id_raw'] AS diff_fields
			FROM unique_new n JOIN unique_deleted d ON {rekey_join}
			WHERE n.id_key IS DISTINCT FROM d.id_key
		),
		tagged AS (
			SELECT COALESCE(c.id_key, p.id_key) AS id,
				NULL::VARCHAR AS old_id,
				CASE
					{new_case}
					{deleted_case}
					{changed_case}
				END AS category,
				COALESCE(c.name_value, p.name_value) AS name,
				COALESCE(c.rank_value, p.rank_value) AS rank,
				COALESCE(c.meso_id_value, p.meso_id_value) AS meso_id,
				-- Fields list is only meaningful on changed entries where both sides exist
				{fields_case} AS diff_fields
			FROM c FULL OUTER JOIN p USING (id_key)
		),
		filtered_tagged AS (
			SELECT *
			FROM tagged t
			WHERE category IS NOT NULL
			AND NOT (category = 'new' AND EXISTS (SELECT 1 FROM rekeys r WHERE r.id = t.id))
			AND NOT (category = 'deleted' AND EXISTS (SELECT 1 FROM rekeys r WHERE r.old_id = t.id))
		),
		combined AS (
			SELECT category, id, old_id, name, rank, meso_id, diff_fields
			FROM filtered_tagged
			UNION ALL
			SELECT 'changed' AS category, id, old_id, name, rank, meso_id, diff_fields
			FROM rekeys
		)
		SELECT
			category,
			COUNT(*) AS cnt,
			list(struct_pack(id := id, old_id := old_id, name := name, rank := rank, meso_id := meso_id, fields := diff_fields))[1:{SAMPLE_CAP}] AS samples
		FROM combined
		GROUP BY category
	"""
	# Execute diff in one pass against both parquets
	rows = db.execute(query, {'cur': cur_parquet_url, 'prev': prev_parquet_url}).fetchall()
	# Collect scope totals for denominator and suspicion computation
	scope = db.execute(f"""
		SELECT
			(SELECT COUNT(*) FROM read_parquet($prev) WHERE {scope_where}) AS prev_scope,
			(SELECT COUNT(*) FROM read_parquet($cur)  WHERE {scope_where}) AS cur_scope
	""", {'cur': cur_parquet_url, 'prev': prev_parquet_url}).fetchone()
	# Build category-keyed dict from the tagged result rows
	by_cat = {category: (cnt, samples) for category, cnt, samples in rows}
	# Extract per-category counts with zero defaults for missing categories
	counts = {
		'new':     by_cat.get('new',     (0, []))[0],
		'changed': by_cat.get('changed', (0, []))[0],
		'deleted': by_cat.get('deleted', (0, []))[0],
	}
	# Compute relative delta ratio for suspicion flagging
	prev_scope, cur_scope = int(scope[0]), int(scope[1])
	# Use prev scope as denominator, fall back to 1 for first-ever releases to avoid div-by-zero
	denom = max(prev_scope, 1)
	# Largest absolute delta across categories drives suspicion detection
	max_delta = max(counts['new'], counts['changed'], counts['deleted'])
	# Source is suspicious when the largest delta exceeds the configured ratio threshold
	suspicious = (max_delta / denom) > SUSPICIOUS_RATIO
	# Tighter cap applied to suspicious sources prevents runaway sample arrays
	cap = SUSPICIOUS_SAMPLE_CAP if suspicious else SAMPLE_CAP
	# Extract samples for each category honoring the applicable cap
	new_samples     = _cap_samples(by_cat.get('new',     (0, []))[1], cap)
	changed_samples = _cap_samples(by_cat.get('changed', (0, []))[1], cap)
	deleted_samples = _cap_samples(by_cat.get('deleted', (0, []))[1], cap)
	# Flag truncation when any category would have exceeded the applicable cap
	truncated = (
		counts['new']     > cap or
		counts['changed'] > cap or
		counts['deleted'] > cap
	)
	# Build scalar diff block for manifest injection
	diff_block = {
		'from':       prev_parquet,
		'kind':       kind,
		'counts':     counts,
		'scope':      {'prev': prev_scope, 'cur': cur_scope},
		'suspicious': suspicious,
		'truncated':  truncated,
	}
	# Build sidecar slice for combined diff.json write
	sidecar = {'new': new_samples, 'changed': changed_samples, 'deleted': deleted_samples}
	# Return both halves of the result for caller assembly
	return diff_block, sidecar

# Check whether a parquet file contains a specific column name

def _column_exists(db, path, column):
	# Resolve backend-aware parquet URL for DuckDB describe query
	parquet_url = _duck_path(path)
	# Query DuckDB describe output for one parquet and count matching columns
	count = db.execute("SELECT COUNT(*) FROM (DESCRIBE SELECT * FROM read_parquet($path)) d WHERE d.column_name = $column", {'path': parquet_url, 'column': column}).fetchone()[0]
	# Return boolean column existence marker
	return bool(count)

# Keep only candidate columns that exist on both parquets

def _common_columns(db, cur_path, prev_path, candidates):
	# Return candidates present on both current and previous release parquets
	return [col for col in candidates if _column_exists(db, cur_path, col) and _column_exists(db, prev_path, col)]

# Collect capped first-release samples mirroring full-diff entry shape

def _collect_first_release_samples(db, cur_path, cap, scope_expr, id_col='id_raw', name_col='name_clean', rank_col='rank_clean', meso_id_col=None):
	# Resolve backend-aware parquet URL for DuckDB reads
	cur_parquet_url = _duck_path(cur_path)
	# Build optional rank expression when rank column is absent on the current parquet
	rank_expr = rank_col if _column_exists(db, cur_path, rank_col) else 'NULL'
	# Build optional name expression when name column is absent on the current parquet
	name_expr = name_col if _column_exists(db, cur_path, name_col) else 'NULL'
	# Build optional meso id expression when the release carries canonical ids
	meso_expr = f"{meso_id_col}::VARCHAR" if meso_id_col and _column_exists(db, cur_path, meso_id_col) else 'NULL::VARCHAR'
	# Run bounded SELECT with LIMIT to avoid loading massive first-release datasets into Python
	rows = db.execute(f"""
		SELECT {id_col}::VARCHAR AS id, {name_expr} AS name, {rank_expr} AS rank, {meso_expr} AS meso_id
		FROM read_parquet($cur)
		WHERE COALESCE({scope_expr}, FALSE)
		LIMIT {cap}
	""", {'cur': cur_parquet_url}).fetchall()
	# Build entry dicts dropping rank when NULL for consistency with _normalize_entry
	return [_normalize_entry({'id': r[0], 'name': r[1], 'rank': r[2], 'meso_id': r[3]}) for r in rows]

# Slice sample arrays to the applicable cap and normalize DuckDB struct rows to dicts
def _cap_samples(samples, cap):
	# DuckDB returns struct rows as dicts already; slice to cap for safety
	capped = samples[:cap] if samples else []
	# Drop the fields key on entries where it is empty to keep JSON lean for new/deleted categories
	return [_normalize_entry(entry) for entry in capped]

# Drop empty fields list and coerce None rank to absent key for cleaner JSON
def _normalize_entry(entry):
	# Start with id/name since both are always present
	out = {'id': entry.get('id'), 'name': entry.get('name')}
	# Include rank when non-null for UI triage
	if entry.get('rank') is not None: out['rank'] = entry['rank']
	# Include previous source id for rekey-only changes so operators can see the old upstream id
	if entry.get('old_id') is not None: out['old_id'] = entry['old_id']
	# Include canonical meso id when available for stable UI redirects
	if entry.get('meso_id') is not None: out['meso_id'] = entry['meso_id']
	# Include fields only when changed-detection produced at least one match
	fields = entry.get('fields')
	if fields: out['fields'] = list(fields)
	# Return cleaned entry dict ready for JSON serialization
	return out

# Resolve one parquet path into a DuckDB-readable URL for the active backend
def _duck_path(path):
	# Map local filesystem paths to themselves and S3-backed paths to s3:// URLs
	return storage.parquet_url(path)

# Emit one grep-friendly summary line per source for incident triage
def _log_source_summary(name, block):
	# Distinct log shape for skipped sources so operators can filter quickly
	if block.get('note') == 'source file unchanged':
		mesologger.info(f"[diff] {name} skipped source_file_unchanged")
		return
	# Build parts list so we can compose the log line in one format call
	parts = [
		f"prev={block['scope']['prev']}",
		f"cur={block['scope']['cur']}",
		f"new={block['counts']['new']}",
		f"changed={block['counts']['changed']}",
		f"deleted={block['counts']['deleted']}",
		f"suspicious={'true' if block['suspicious'] else 'false'}",
	]
	# Append truncated marker only when it applies so normal lines stay short
	if block['truncated']: parts.append('truncated=true')
	# Emit single-line summary matching the queries.py style
	mesologger.info(f"[diff] {name} " + ' '.join(parts))
