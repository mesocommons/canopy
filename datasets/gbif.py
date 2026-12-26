# GBIF occurrence taxonomy: the COL XR release behind GBIF's live matching index
import os
import re
import shutil
import zipfile
import duckdb

from .. import SRC_DIR, TMP_DIR, settings
from ..utils.downloader import get_local_source_file
from ..utils.filehandlers import fetch, get_file
from ..utils.log import mesologger
from ..utils.s3 import storage
from ..utils.state import get_source_state
from ..utils.queries import build_rank_and_status, coldp_vernacular, find_hybrids, name_cleanup, validate, write_to_disc
from .col import add_coldp_distributions, coldp_references, coldp_citation, coldp_dataset_key

# Select the rolling GBIF checklist, not the release advertised by the registry
CHECKLIST_KEY = '7ddf754f-d193-4cc9-b351-99906754a03b'
# Use the GBIF source key for the numbered XR release selected by its matcher
source = {
	'name': 'gbif',
	'citation': 'Catalogue of Life Extended Release used by GBIF, YYYY-MM-DD',
}

# Fetch a numbered export and preserve its key in the source filename for offline processing
async def update_gbif(session):
	# Mark the source change before checking the matching index
	mesologger.info("############### Starting GBIF Update ###############")
	# Do not reuse mutable fetch state across timer runs
	current = source.copy()
	# Use the ordinary Base downloader locally when aria2 is unavailable; S3 streams directly
	if storage.is_s3() or shutil.which('aria2c'): current['use_aria'] = 4
	# Check the exact export before the generic date-based cache can reuse an unrelated ZIP
	cached = get_local_source_file(current['name'])
	# A date alone cannot distinguish the frozen Backbone from a pinned XR export
	pin = re.fullmatch(r'gbif\.(\d{8})\.(\d+)\.zip', cached or '')
	# The cruncher must use the download host's selection, even after a matcher change
	if not settings.CHECK_FOR_DOWNLOADS and not pin: raise RuntimeError('No pinned COL XR source; run --download -d gbif first')
	# Ask the matcher only during download checks. Offline runs use the archived key.
	key = await matching_dataset(session) if settings.CHECK_FOR_DOWNLOADS else pin[2]
	# Record the exact release behind the rolling checklist in the manifest
	current['clb_dataset_key'] = key
	# Download that numbered export even if a newer XR release is available
	current['url'] = f'https://api.checklistbank.org/dataset/{key}/export.zip?extended=true&format=ColDP'
	# Keep the release key after the date so offline processing can recover both
	current['suffix'] = f'.{key}.zip'
	# Resolve the issue date and citation together on the download host
	if settings.CHECK_FOR_DOWNLOADS:
		# Use the numbered release date, not the export job's HTTP modification time
		async with session.get(f'https://api.checklistbank.org/dataset/{key}') as response:
			# Do not interpret an API error as release metadata
			response.raise_for_status()
			# Use a single response for the cache date and the published citation
			dataset = await response.json()
		# A different key or a Base release cannot identify the matcher export
		if dataset['origin'] != 'xrelease' or str(dataset['key']) != key: raise ValueError('GBIF did not select a COL XR release')
		# Let fetch use its ordinary date comparison only after verifying the exact pin
		current['timestamp_remote'] = int(dataset['issued'].replace('-', ''))
		# A date-only cache comparison would miss a different release on the same day or a rollback
		if cached and int(cached.split('.')[1]) >= current['timestamp_remote'] and cached != f"gbif.{current['timestamp_remote']}.{key}.zip":
			raise RuntimeError(f'Cached {cached} conflicts with GBIF matching dataset {key}')
		# Distinguish the matcher release from curated Base in credits
		current['citation'] = coldp_citation(dataset).replace(' XR).', ' XR), as used by the GBIF matching index.')
	else:
		# Offline processing must not overwrite the download host's citation with the generic label
		stored = get_source_state(current['name']) or {}
		# Only reuse the citation for the actual archive pin
		if stored.get('clb_dataset_key') == key and stored.get('citation'): current['citation'] = stored['citation']
	# Offline runs use the issue date preserved in the archive filename
	stamp = current['timestamp_remote'] if settings.CHECK_FOR_DOWNLOADS else int(pin[1])
	# Check the existing parquet before fetch decides whether to reuse it
	processed = get_file(current['name'])
	# Parquet names contain only a date. A same-day match also needs the correct archive key.
	if processed and (int(processed.split('.')[1]) > stamp or (int(processed.split('.')[1]) == stamp and (not pin or pin[2] != key))):
		raise RuntimeError('Cannot verify the processed COL XR release against the GBIF matching index')
	# Require the exact pin before fetch records the source state or hydrates a previous ZIP
	current['expected_download'] = f'gbif.{stamp}.{key}.zip'
	# Expose the numbered release in the log for comparisons with occurrence data
	mesologger.info(f'GBIF matching index uses COL XR dataset {key}')
	# Let fetch check the cached parquet before retrieving the ZIP from S3
	changed = await fetch(session, current)
	# Keep transfer controls out of the release metadata
	current.pop('expected_download')
	# Do not unpack the archive on the download-only host
	if not settings.DOWNLOAD_ONLY and (changed or settings.FORCE): process_gbif(current)
	# Pass the same release identity to fuse whether the parquet was reused or rebuilt
	return current

# Preserve both the taxonomic hierarchy and the accepted targets of plant and fungal usages
def process_gbif(source: dict):
	# Use the local archive prepared by fetch, including hydrated S3 sources
	path = source.get('local_path') or os.path.join(SRC_DIR, source['latest_download'])
	# Read names, references and enrichment from the same numbered release
	with zipfile.ZipFile(path) as archive, duckdb.connect(':memory:') as db:
		# Reject a redirected or incorrectly cached export before reading gigabytes of data
		if coldp_dataset_key(archive) != source['clb_dataset_key']: raise ValueError('COL XR archive does not match the GBIF dataset key')
		# Keep temporary data inside Canopy's selected workspace
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Load all identifiers as text, including numeric-looking usage IDs
		names = db.read_csv(archive.open('NameUsage.tsv'), delimiter='\t', quotechar='\0', null_padding=True, all_varchar=True)
		# Keep raw names for molecular records, which cannot pass through Latin name cleanup
		db.execute("""
			CREATE TABLE gbif AS SELECT
				-- Preserve the exact usage and status even when several names share one accepted target
				"col:ID" AS id_raw, "col:status" AS status_raw,
				-- Only accepted and provisionally accepted usages contribute hierarchy links
				CASE WHEN "col:status" IN ('accepted','provisionally accepted') THEN "col:parentID" END AS parent_raw,
				-- For other supported statuses, parentID identifies an accepted name, not a higher rank
				CASE WHEN "col:status" IN ('synonym','ambiguous synonym','misapplied') THEN "col:parentID" END AS accepted_raw,
				-- Keep the original label and rank for exact source lookups
				"col:scientificName" AS name_raw, "col:rank" AS rank_raw,
				-- Keep molecular codes out of scientific name matching without losing their IDs
				CASE WHEN "col:rank" <> 'unranked' THEN lower("col:scientificName") END AS name_clean,
				-- Preserve explicit hybrid evidence even when the name lacks a multiplication sign
				"col:authorship" AS author_raw, "col:notho" IS NOT NULL AS hybrid,
				-- Kingdom roots carry their own name but may have an empty kingdom field
				lower(CASE WHEN "col:rank" = 'kingdom' THEN "col:scientificName" ELSE "col:kingdom" END) AS kingdom,
				-- Retain the supplied lineage separately from the direct parent link
				lower("col:phylum") AS phylum, lower("col:class") AS class, lower("col:order") AS "order",
				lower("col:family") AS family, lower("col:genus") AS genus, lower("col:species") AS species,
				-- Join publication records by reference ID, not by name
				"col:nameReferenceID" AS ref_id,
				-- Keep a four-digit fallback when the reference has no issue year
				NULLIF(regexp_extract("col:combinationAuthorshipYear", '[0-9]{4}'), '')::USMALLINT AS year,
				-- Keep taxon IDs, name IDs and links separate until each format is parsed
				"col:alternativeID" AS taxon_ids, "col:nameAlternativeID" AS name_ids, "col:link" AS link_raw
			FROM names;
		""")
		# Older ColDP releases leave synonym kingdom empty; only accepted targets supply scope
		db.execute("""
			UPDATE gbif AS u SET kingdom = a.kingdom FROM gbif AS a
			WHERE u.kingdom IS NULL AND u.accepted_raw = a.id_raw AND a.status_raw IN ('accepted','provisionally accepted')
				AND a.kingdom IN ('plantae','fungi');
			-- Filter only after synonyms have inherited the kingdom of their accepted target
			DELETE FROM gbif WHERE kingdom IS NULL OR kingdom NOT IN ('plantae','fungi');
		""")
		# Retain structured cross-references before cleaning scientific names
		add_identifiers(db)
		# Read the same reference fields as curated Base
		refs = coldp_references(archive, db)
		# Prefer the issue year, then the combination year, then a year at the end of the title
		db.execute(r"""
			UPDATE gbif SET year = coalesce(
				CASE WHEN flatten(r.issued."date-parts")[1] >= 0 THEN flatten(r.issued."date-parts")[1] END,
				gbif.year, NULLIF(regexp_extract(r.title, '\(([0-9]{4})\)\s*$', 1), '')::USMALLINT)
			FROM refs r WHERE ref_id = r.id;
			-- The release-local reference ID has no further use after the year lookup
			ALTER TABLE gbif DROP COLUMN ref_id;
		""")
		# Capture hybrid markers before normalizing the scientific name
		find_hybrids(db, source)
		# Apply the shared spelling rules only to the matching field
		name_cleanup(db, source)
		# Preserve raw status alongside the common acceptance flags
		build_rank_and_status(db, source)
		# Require a unique, nonempty source graph before joining occurrence identifiers
		rows, distinct_ids = db.execute('SELECT count(*), count(distinct id_raw) FROM gbif').fetchall()[0]
		# Reject an empty export or IDs that cannot identify a single usage
		if not rows or rows != distinct_ids: raise ValueError('Empty or non-unique GBIF XR usage graph')
		# A misapplied usage is not a normal synonym but still has an accepted target
		invalid = db.execute("""
			SELECT count(*) FROM gbif u LEFT JOIN gbif a ON u.accepted_raw = a.id_raw AND a.accepted AND u.kingdom = a.kingdom
			WHERE u.status_raw IN ('synonym','ambiguous synonym','misapplied') AND a.id_raw IS NULL
		""").fetchall()[0][0]
		# Do not publish synonym links that point outside the accepted set
		if invalid: raise ValueError(f'{invalid:,} XR usages have no in-scope accepted target')
		# Read vernacular IDs as text so numeric-looking keys still match the usage table
		vernacular = db.read_csv(archive.open('VernacularName.tsv'), delimiter='\t', quotechar='\0', null_padding=True, all_varchar=True)
		# Use the same language codes as Base when combining common names
		coldp_vernacular(vernacular, db, source)
		# Resolve geographic codes independently of vernacular coverage
		add_coldp_distributions(archive, db, source['name'])
		# Add only properties with existing Meso consumers
		add_traits(archive, db)
		# Validate Latin names without reporting hundreds of thousands of molecular codes as spelling errors
		validate(db, source)
		# Publish only the validated, complete source graph
		write_to_disc(db, source)

# Keep multiple distinct IDs per usage instead of arbitrarily picking one authority link
def add_identifiers(db):
	# Keep name-level and concept-level evidence separate when the namespace differs
	patterns = {
		# Remove the optional release suffix without changing the WFO identifier
		'wfo': ('taxon_ids', r'(?:^|,)wfo:(wfo-[0-9]+)(?:-[0-9]{4}-[0-9]{2})?(?:$|\b)'),
		# Match each identifier at a token boundary to avoid partial numeric matches
		'inaturalist': ('taxon_ids', r'(?:^|,)inat:([0-9]+)\b'),
		'wikidata': ('taxon_ids', r'(?:^|,)wikidata:(Q[0-9]+)\b'),
		'itis': ('taxon_ids', r'(?:^|,)tsn:([0-9]+)\b'),
		'ncbi': ('taxon_ids', r'(?:^|,)ncbi:txid([0-9]+)\b'),
		# GRIN also uses prefixed tokens such as gen: values, not just numbers
		'grin': ('taxon_ids', r'(?:^|,)grin:([^,]+)'),
		'iucn': ('taxon_ids', r'(?:^|,)iucn:([0-9]+)\b'),
		# IPNI and Tropicos refer to published names rather than taxon concepts
		'ipni': ('name_ids', r'(?:^|,)ipni:([0-9]+-[0-9]+)\b'),
		'tropicos': ('name_ids', r'(?:^|,)tropicos:([0-9]+)\b'),
		# Extract the record key from the Index Fungorum URL
		'fungorum': ('link_raw', r'indexfungorum\.org/Names/NamesRecord\.asp\?RecordID=([0-9]+)'),
		# Keep the complete hyphenated identifier from the POWO name link
		'powo': ('link_raw', r'urn:lsid:ipni\.org:names:([0-9]+-[0-9]+)'),
	}
	# Keep the source list order from affecting repeated builds
	fields = [f"NULLIF(list_sort(list_distinct(regexp_extract_all({field}, '{pattern}', 1))), []) AS {authority}_ids" for authority, (field, pattern) in patterns.items()]
	# Project only scoped usages and discard the raw concatenated strings
	db.execute(f"CREATE OR REPLACE TABLE gbif AS SELECT * EXCLUDE(taxon_ids, name_ids, link_raw), {', '.join(fields)} FROM gbif")

# Map positive usage evidence only; absence is not a negative assertion
def add_traits(archive, db):
	# Older XR releases provide only the header
	props = db.read_csv(archive.open('TaxonProperty.tsv'), delimiter='\t', quotechar='\0', header=True, all_varchar=True)
	# Group by exact usage ID so statements from different sources cannot multiply rows
	db.execute("""
		CREATE OR REPLACE TABLE gbif AS WITH properties AS (
			SELECT "col:taxonID" AS id_raw, "col:property" AS trait, "col:value" AS val FROM props
		), flags AS (
			SELECT id_raw,
				-- A herbaceous growth form alone does not imply culinary use. Require flavoring evidence too.
				NULLIF(bool_or(trait = 'habit' AND val = 'herb') AND bool_or(trait = 'Economic Use - Food additives' AND val = 'flavoring'), false) AS herb,
				-- Record documented folk or pharmaceutical use, not clinical efficacy
				NULLIF(bool_or(trait = 'Economic Use - Medicines' AND val IN ('folklore','source of pharmaceutical agent')), false) AS medicinal,
				-- Animal feed is not evidence of human consumption
				NULLIF(bool_or(trait = 'Economic Use - Human food'), false) AS edible,
				-- Both source spellings describe food use, not the presence of botanical fruit
				NULLIF(bool_or(trait = 'Economic Use - Human food' AND val IN ('fruit','fruits')), false) AS fruit,
				-- Do not classify every edible plant as a vegetable
				NULLIF(bool_or(trait = 'Economic Use - Human food' AND val = 'vegetable'), false) AS vegetable,
				-- Stimulant use alone does not qualify for the psychoactive flag
				NULLIF(bool_or(trait = 'Economic Use - Social' AND val IN ('hallucinogen','narcotic','psychoactive')), false) AS psychoactive,
				-- Reserve useful for recorded material or fuel use
				NULLIF(bool_or(trait IN ('Economic Use - Materials','Economic Use - Fuels')), false) AS useful
			FROM properties GROUP BY id_raw
		)
		-- Retain every usage with NULL flags when the release lacks property records
		SELECT * FROM gbif LEFT JOIN flags USING (id_raw);
	""")

# Discover the matching release only on the download host
async def matching_dataset(session):
	# GBIF's main index can lag the public COL download by several months
	async with session.get('https://api.gbif.org/v2/species/match/metadata', params={'checklistKey': CHECKLIST_KEY}) as response:
		# Do not fall back to an unrelated rolling export on API failure
		response.raise_for_status()
		# Ignore secondary indexes such as the legacy Backbone
		index = (await response.json())['mainIndex']
	# Use the same text representation as the archive filename and metadata header
	key = str(index['clbDatasetKey'])
	# Require the rolling XR checklist and a numbered ChecklistBank export
	if index['datasetKey'] != CHECKLIST_KEY or not key.isdecimal(): raise ValueError('Invalid GBIF matching index')
	# Pin both the download and the citation to this release
	return key
