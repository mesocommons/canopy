# Catalogue of Life Base combines expert checklists into a curated taxonomy.
# Import the latest Base independently of the XR release selected by GBIF.
# ChecklistBank publishes numbered releases roughly monthly. The working project is not a release.
# Working project: https://api.checklistbank.org/dataset/3
# Example release: https://api.checklistbank.org/dataset/314909 (COL26.4)
# Release configuration: https://raw.githubusercontent.com/CatalogueOfLife/data/master/release-config.yaml
# Governance: https://link.springer.com/article/10.1007/s13127-021-00516-w
# Only use explicit publication years and strict fallbacks because the year affects Meso identity.

source = {
	'name': 'col',
	'url': 'https://download.checklistbank.org/col/latest_coldp.zip',
	'citation': 'Catalogue of Life Base Release, YYYY-MM-DD',
}

# Internal
from ..utils.log import mesologger
from .. import SRC_DIR, TMP_DIR, settings

# File handling
import html, os, re, unicodedata, zipfile
from ..utils.downloader import get_local_source_file
from ..utils.filehandlers import fetch
from ..utils.s3 import storage
from ..utils.state import get_source_state, update_source_state

# DB
import duckdb
from ..utils.queries import publication_filter, name_cleanup, find_hybrids, build_rank_and_status, validate, write_to_disc, coldp_vernacular

# Import shared WGSRPD lookup mapping from canopy config schema
from ..config.schema import WGSRPDLOOKUP

# Fetch curated Base and keep its citation tied to the downloaded archive
async def update_col(session):
	# Mark the start of Base processing separately from GBIF XR
	mesologger.info("############### Updating Catalogue of Life ###############")
	# Keep release metadata local to this run
	current = source.copy()
	# Restore the citation before fetch records an unchanged or offline run
	stored = get_source_state(current['name']) or {}
	# Reuse the numbered release only for the same Base archive
	if stored.get('clb_dataset_key') and stored.get('latest_download') == get_local_source_file(current['name']):
		# The rolling Base filename does not include its ChecklistBank release number
		current['clb_dataset_key'] = stored['clb_dataset_key']
		# Reuse the official authors and DOI without another API request
		current['citation'] = stored['citation']
	# Capture the release key before the download host removes its local ZIP
	current['download_metadata'] = col_download_metadata
	# Use the normal download and processing timestamps for Base
	update_available = await fetch(session, current)
	# Keep the download callback out of release metadata
	current.pop('download_metadata')
	# Backfill existing archives that predate automatic citations
	if settings.CHECK_FOR_DOWNLOADS and current.get('latest_download') and not current.get('clb_dataset_key'):
		# Only retrieve the ZIP when the original download did not record its key
		path = storage.ensure_local(os.path.join(SRC_DIR, current['latest_download']), SRC_DIR)
		# Use the same metadata reader as a fresh download
		current.update(await col_download_metadata(session, path))
		# Save the citation even when no parquet needs rebuilding
		update_source_state(current)
	# Only process new or explicitly requested archives
	if (update_available or settings.FORCE) and not settings.DOWNLOAD_ONLY: process_col(current)
	# Include the archive identity and citation even when the parquet was reused
	return current

# Keep Base scoped to accepted usages even when newer exports give synonyms a kingdom
def process_col(source: dict):
	# Resolve local source path (already ensured by fetch in S3 mode)
	source_path = source.get('local_path') or f"{SRC_DIR}/{source['latest_download']}"
	# Keep all extension reads tied to the selected Base archive
	with zipfile.ZipFile(source_path, 'r') as zip, duckdb.connect(':memory:') as db:
		# Route DuckDB spill files to canopy temp directory
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Disable quoting for unescaped quotes. Read mixed IDs and year ranges as text.
		name_tsv = db.read_csv(zip.open('NameUsage.tsv'), parallel=True, null_padding=True, delimiter='\t', quotechar='\0', dtype={'col:ID': 'VARCHAR', 'col:parentID': 'VARCHAR', 'col:combinationAuthorshipYear': 'VARCHAR'})
		# Read common names separately so multiple languages cannot multiply taxon rows
		vernacular_tsv = db.read_csv(zip.open('VernacularName.tsv'), parallel=True, null_padding=True, delimiter='\t', quotechar='\0')
		# Load typed publication evidence from the matching release
		reference_json = coldp_references(zip, db)
		# Mark the start of the taxonomic projection in the source log
		mesologger.info(f"{source['name']} archive unzipped")
		# Keep accepted plant and fungal usages, including the two kingdom roots
		db.execute(f"""
			CREATE TABLE col AS SELECT
				-- CoL taxon ID, ~633k rows after kingdom filter
				"col:ID" AS id_raw,
				-- full scientific name, lowercased
			 	lower("col:scientificName") AS name_clean,
				-- parent taxon for hierarchy traversal
			 	"col:parentID" AS parent_raw,
				-- taxonomic authority, ~5% null
			 	"col:authorship" AS author_raw,
				-- 16 ranks, species ~544k dominant
			 	"col:rank" AS rank_raw,
				-- Kingdom roots can lack a kingdom field, so use their own scientific names
				lower(CASE WHEN "col:rank" = 'kingdom' THEN "col:scientificName" ELSE "col:kingdom" END) AS kingdom,
				-- 22 phyla, ~99% populated
				lower("col:phylum") AS phylum,
				-- 6 subphyla, only ~3k rows populated
				lower("col:subphylum") AS subphylum,
				-- 106 classes, ~624k populated
				lower("col:class") AS class,
				-- 20 subclasses, only ~25k populated
				lower("col:subclass") AS subclass,
				-- 536 orders, ~612k populated
				lower("col:order") AS "order",
				-- 2177 families, ~611k populated
				lower("col:family") AS family,
				-- 389 subfamilies, ~236k populated (~37%)
				lower("col:subfamily") AS subfamily,
				-- ~29k distinct genera, ~596k populated
				lower("col:genus") AS genus,
				-- ~22k distinct epithets, only ~52k populated (infraspecific taxa)
				lower("col:species") AS species,
				-- Use a combination year only if the reference lacks an issue year
				CAST(NULLIF(regexp_extract("col:combinationAuthorshipYear", '\\d{{4}}', 0), '') AS USMALLINT) AS year,
				-- notho marks hybrids, ~9k rows
			 	CAST ("col:notho" IS NOT NULL AS BOOLEAN) AS hybrid,
				-- accepted or provisionally accepted
			 	"col:status" AS status_raw,
				-- ~2k extinct taxa
			 	CAST("col:extinct" AS BOOLEAN) AS extinct,
				-- external URLs: IPNI, Fungorum, Tropicos, WFO
				"col:link" AS link_raw
			FROM name_tsv n
			-- Kingdom alone cannot exclude synonyms in recent Base releases
			WHERE "col:status" IN ('accepted','provisionally accepted')
			AND lower(CASE WHEN "col:rank" = 'kingdom' THEN "col:scientificName" ELSE "col:kingdom" END) IN ('plantae','fungi')
		""")
		# Count the scoped records before attaching any extension data
		mesologger.info(f"Loaded {db.execute('SELECT COUNT(*) FROM ' + source['name']).fetchall()[0][0]:,} plants & fungi from {source['name']}")
		# Map Base and XR distribution records consistently
		add_coldp_distributions(zip, db, 'col')
		# Resolve publication details from the name reference, not the taxon identifier
		db.execute(f"""
			ALTER TABLE col ADD COLUMN publication_short VARCHAR;
			ALTER TABLE col ADD COLUMN bhl_title UINTEGER;
			UPDATE col SET
				-- issued.date-parts -> year, preferred over combinationAuthorshipYear
			 	year = COALESCE(
		 			CASE WHEN NOT signbit(flatten(r.issued."date-parts")[1]) THEN flatten(r.issued."date-parts")[1] ELSE NULL END,
		 			col.year,
		 			-- strict title fallback -> trailing parenthesized year only, e.g. "... (1957)"
		 			CAST(NULLIF(REGEXP_EXTRACT(r.title, '\\((\\d{{4}})\\)\\s*$', 1), '') AS USMALLINT)
		 		),
				-- container-title -> short publication name, max 120 chars
			 	publication_short = substring(trim(REGEXP_EXTRACT(REGEXP_REPLACE(r."container-title", '^(In: |in )', ''), { publication_filter }, 1)), 1, 120),
				-- DOI -> BHL title ID when DOI contains bhl.title pattern
				bhl_title = NULLIF(REGEXP_EXTRACT(lower(r.DOI), 'bhl\\.title\\.(\\d+)', 1),'')
			FROM name_tsv n JOIN reference_json r ON n."col:nameReferenceID" = r.id WHERE n."col:ID" = col.id_raw;
		""")
		# Report how many records have a usable publication label
		mesologger.info(f"Added {db.execute('SELECT COUNT(publication_short) FROM ' + source['name']).fetchall()[0][0]:,} publications to {source['name']}")
		# Use the same language mapping as the XR processor
		coldp_vernacular(vernacular_tsv, db, source)
		# Capture the hybrid marker before name cleanup removes it
		find_hybrids(db, source)
		# Normalize scientific names for matching across checklists
		name_cleanup(db, source)
		# Translate Base ranks and statuses into the values used by fuse
		build_rank_and_status(db, source)
		# Preserve links to other authorities before discarding the raw URLs
		external_col_ids(db, source)
		# Report malformed names in the final projection
		validate(db, source)
		# Save the normalized Base independently of the GBIF matcher release
		write_to_disc(db, source)

# Keep the reference schema explicit even when sparse DOI records occur late in the file
def coldp_references(archive, db):
	# Earlier releases used a JSON array rather than JSON Lines
	filename = 'reference.jsonl' if 'reference.jsonl' in archive.namelist() else 'reference.json'
	# Project only the fields consumed by publication and year extraction
	return db.read_json(archive.open(filename), columns={
		'id': 'VARCHAR', 'issued': 'STRUCT("date-parts" BIGINT[][], literal VARCHAR)',
		'title': 'VARCHAR', 'container-title': 'VARCHAR', 'DOI': 'VARCHAR',
	})

# Enrich both ColDP sources from the same native and regional distribution data
def add_coldp_distributions(archive, db, target):
	# New releases mix numeric area identifiers and text codes
	distribution_tsv = db.read_csv(archive.open('Distribution.tsv'), parallel=True, null_padding=True, delimiter='\t', quotechar='\0', dtype={'col:areaID': 'VARCHAR', 'col:taxonID': 'VARCHAR'})
	# Materialize once for text resolution and habitat aggregation
	db.execute('CREATE TEMP TABLE col_distribution AS SELECT * FROM distribution_tsv')
	# Build the small normalized name lookup before resolving free text
	db.execute('CREATE TEMP TABLE col_name_lookup(normalized_name VARCHAR, location_code VARCHAR)')
	# Store unique geographic names with the most specific useful codes
	db.executemany('INSERT INTO col_name_lookup VALUES (?, ?)', list(build_wgsrpd_name_lookup().items()))
	# Resolve text areas to the same codes used by the other sources
	create_col_area_lookup(db, target)
	# Keep native status distinct from general presence
	apply_col_habitats(db, target)
	# Report mapped coverage rather than raw distribution counts
	native, regions = db.execute(f'SELECT count(native_to), count(regions) FROM {target}').fetchall()[0]
	# Identify which release supplied the distribution records
	mesologger.info(f'Added native habitats to {native:,} and regions to {regions:,} {target} usages')

# Extract external IDs from link_raw URLs into dedicated columns, then drop link_raw
def external_col_ids(db: duckdb.DuckDBPyConnection, source: dict):
	# Index Fungorum ID from URL, ~156k matched
	db.execute(f"""
		ALTER TABLE {source['name']} ADD COLUMN IF NOT EXISTS fungorum_id UINTEGER;
		UPDATE col SET fungorum_id = REGEXP_EXTRACT(link_raw, '(?:https?://)?www\\.indexfungorum\\.org/Names/NamesRecord\\.asp\\?RecordID=(\\d+)', 1)
		WHERE link_raw LIKE '%indexfungorum.org/Names/NamesRecord.asp?RecordID=%'
	""")
	# Track fungal name links independently of plant coverage
	mesologger.info(f"""Added { db.execute(f"SELECT COUNT(*) FROM {source['name']} WHERE fungorum_id IS NOT NULL;").fetchall()[0][0] } Fungorum IDs to CoL""")
	# POWO/IPNI ID from LSID URN, ~121k matched. Uses POWO IDs not IPNI as some end in -4
	db.execute(f"""
		ALTER TABLE {source['name']} ADD COLUMN IF NOT EXISTS powo_id VARCHAR;
		UPDATE col SET powo_id = REGEXP_EXTRACT(link_raw, 'urn:lsid:ipni\\.org:names:(\\d+-\\d+)', 1)
		WHERE link_raw LIKE '%urn:lsid:ipni.org:names:%'
	""")
	# Report POWO coverage without treating every LSID as an IPNI record
	mesologger.info(f"""Added { db.execute(f"SELECT COUNT(*) FROM {source['name']} WHERE powo_id IS NOT NULL;").fetchall()[0][0] } POWO IDs to CoL""")
	# WFO ID from worldfloraonline.org URL, ~1.2k matched (very sparse)
	db.execute(f"""
		ALTER TABLE {source['name']} ADD COLUMN IF NOT EXISTS wfo_id VARCHAR;
		UPDATE col SET wfo_id = REGEXP_EXTRACT(link_raw, '(?:https?://)?list\\.worldfloraonline\\.org/(wfo-\\d+)(?:-\\d{4}-\\d{2})?', 1)
		WHERE link_raw LIKE '%worldfloraonline.org/wfo-%'
	""")
	# Count WFO links after removing release suffixes
	mesologger.info(f"""Added { db.execute(f"SELECT COUNT(*) FROM {source['name']} WHERE wfo_id IS NOT NULL;").fetchall()[0][0] } WFO IDs to CoL""")
	# Tropicos ID from tropicos.org URL, ~25k matched
	db.execute(f"""
		ALTER TABLE {source['name']} ADD COLUMN IF NOT EXISTS tropicos_id UINTEGER;
		UPDATE col SET tropicos_id = REGEXP_EXTRACT(link_raw, 'https://www\\.tropicos\\.org/name/(\\d+)', 1)
		WHERE link_raw LIKE '%tropicos.org/name/%'
	""")
	# Report Tropicos coverage before discarding the source links
	mesologger.info(f"""Added { db.execute(f"SELECT COUNT(*) FROM {source['name']} WHERE tropicos_id IS NOT NULL;").fetchall()[0][0] } Tropicos IDs to CoL""")
	# All IDs extracted, drop the raw URL column to save parquet space
	db.execute(f"""ALTER TABLE col DROP COLUMN link_raw;""")


# Build CoL text area lookup: 5 progressively aggressive normalization passes
# (exact -> strip parens -> first semicolon segment -> comma split -> last comma segment)
# then fuzzy match against WGSRPD names, with ISO 2-letter code fallback
def create_col_area_lookup(db: duckdb.DuckDBPyConnection, target: str = 'col'):
	db.execute(f"""
		CREATE TEMP TABLE col_area_lookup AS
		-- collect distinct free-text area strings from distribution rows with gazetteer='text'
		WITH text_areas AS (
			SELECT DISTINCT d."col:area" AS area_raw
			FROM col_distribution d
			JOIN {target} c ON c.id_raw = d."col:taxonID"
			WHERE lower(d."col:gazetteer") = 'text' AND d."col:area" IS NOT NULL AND len(trim(d."col:area")) > 0
		),
		-- 5 progressively aggressive text extraction passes, ordered by specificity
		candidates AS (
			-- pass 0: exact raw text
			SELECT area_raw, area_raw AS candidate, 0 AS ord FROM text_areas
			UNION ALL
			-- pass 1: strip parenthesized qualifiers e.g. "Brazil (south)"
			SELECT area_raw, trim(regexp_replace(area_raw, '\\([^)]*\\)', '', 'g')) AS candidate, 1 AS ord FROM text_areas
			UNION ALL
			-- pass 2: take first semicolon-delimited segment
			SELECT area_raw, trim(split_part(area_raw, ';', 1)) AS candidate, 2 AS ord FROM text_areas WHERE area_raw LIKE '%;%'
			UNION ALL
			-- pass 3: split on commas and try each segment
			SELECT area_raw, trim(value) AS candidate, 3 AS ord FROM text_areas, unnest(string_split(area_raw, ',')) AS t(value)
			UNION ALL
			-- pass 4: last comma segment (often the country in "city, country" patterns)
			SELECT area_raw, trim(regexp_extract(area_raw, '([^,]+)$', 1)) AS candidate, 4 AS ord FROM text_areas WHERE area_raw LIKE '%,%'
		),
		-- normalize candidates: strip diacritics, punctuation, collapse whitespace
		norm AS (
			SELECT area_raw, candidate, ord,
				lower(trim(regexp_replace(regexp_replace(replace(
					regexp_replace(
						translate(replace(lower(candidate), '&', ' and '), 'àáâãäåāăąçćčďèéêëēėęěìíîïīįıñńňòóôõöøōřśšùúûüūýÿžźż', 'aaaaaaaaacccdeeeeeeeeiiiiiiinnnooooooorssuuuuuyyzzz'),
						'[\\.`]+', '', 'g'
					),
					'''', ''
				),
				'[^a-z0-9]+', ' ', 'g'),
				'\\s+', ' ', 'g'))) AS normalized
			FROM candidates WHERE candidate IS NOT NULL AND len(trim(candidate)) > 0
		),
		-- join normalized candidates against WGSRPD lookup, keep best match per area_raw
		matched AS (
			SELECT n.area_raw, m.location_code,
				ROW_NUMBER() OVER (PARTITION BY n.area_raw ORDER BY n.ord ASC, length(n.candidate) DESC) AS rn
			FROM norm n JOIN col_name_lookup m ON m.normalized_name = n.normalized
		),
		-- bare 2-letter codes (e.g. "BR") used as ISO fallback when no WGSRPD match
		iso_fallback AS (
			SELECT area_raw, lower(trim(area_raw)) AS location_code
			FROM text_areas
			WHERE regexp_matches(trim(area_raw), '^[A-Za-z]{{2}}$')
		)
		SELECT area_raw, location_code FROM matched WHERE rn = 1
		UNION ALL
		SELECT i.area_raw, i.location_code
		FROM iso_fallback i LEFT JOIN matched m ON m.area_raw = i.area_raw AND m.rn = 1
		WHERE m.area_raw IS NULL
	""")

# Apply habitat aggregation from Distribution.tsv (3 gazetteer types: tdwg, iso, text)
# Produces native_to ~2.3k rows (native flag set) and regions ~344k rows (any occurrence)
def apply_col_habitats(db: duckdb.DuckDBPyConnection, target: str = 'col'):
	db.execute(f"""
		-- Unify all 3 gazetteer types into one base table with resolved location codes
		CREATE OR REPLACE TEMP TABLE habitat_base AS
		SELECT d."col:taxonID" AS id,
			COALESCE(
				-- tdwg/iso: use areaID directly, strip '-oo' country-level suffix
				CASE WHEN lower(d."col:gazetteer") in ('tdwg','iso') THEN replace(lower(d."col:areaID"::VARCHAR),'-oo','') END,
				-- text: use the fuzzy-matched WGSRPD code from col_area_lookup
				CASE WHEN lower(d."col:gazetteer") = 'text' THEN m.location_code END
			) AS location,
			-- native flag from either degreeOfEstablishment or establishmentMeans
			(d."col:degreeOfEstablishment" = 'native' OR d."col:establishmentMeans" = 'native') AS native_flag
		FROM col_distribution d LEFT JOIN col_area_lookup m ON m.area_raw = d."col:area"
		WHERE lower(d."col:gazetteer") in ('tdwg','iso','text');
		ALTER TABLE {target} ADD COLUMN IF NOT EXISTS native_to VARCHAR[];
		ALTER TABLE {target} ADD COLUMN IF NOT EXISTS regions VARCHAR[];
		-- native_to: only locations where native flag is set (~2.3k taxa)
		WITH native_habitats AS (
			SELECT id, list_distinct(array_agg(location)) AS locations
			FROM habitat_base WHERE native_flag AND location IS NOT NULL GROUP BY id
		)
		UPDATE {target} SET native_to = h.locations FROM native_habitats h WHERE {target}.id_raw = h.id;
		-- regions: all locations regardless of native status (~344k taxa)
		WITH region_habitats AS (
			SELECT id, list_distinct(array_agg(location)) AS locations
			FROM habitat_base WHERE location IS NOT NULL GROUP BY id
		)
		UPDATE {target} SET regions = h.locations FROM region_habitats h WHERE {target}.id_raw = h.id;
	""")

# Build normalized reverse lookup from WGSRPD names to codes
# Prefers level-3 (country) matches over broader regions when names collide
def build_wgsrpd_name_lookup() -> dict:
	# A place name can identify areas at more than one geographic level
	name_to_candidates = {}
	# Consider all levels before choosing a preferred code
	for key, data in WGSRPDLOOKUP.items():
		# Entries without a label cannot resolve a text-only distribution
		if not isinstance(data, dict) or not data.get('name'): continue
		# Match the spelling rules used for free-text area candidates
		normalized = normalize_area_name(str(data['name']))
		# Retain the geographic level so repeated names can be ranked later
		name_to_candidates.setdefault(normalized, []).append((int(data.get('level', 0)), str(key).lower()))
	# Prefer canonical country/region levels when names collide across levels
	level_priority = {3: 0, 2: 1, 4: 2, 1: 3}
	# The SQL join needs one code per normalized name
	lookup = {}
	# Resolve collisions within each spelling, not across unrelated areas
	for normalized, candidates in name_to_candidates.items():
		# Prefer the shorter code when two areas have equal level priority
		candidates.sort(key=lambda item: (level_priority.get(item[0], 9), len(item[1])))
		# Keep the preferred match so the join cannot duplicate distribution rows
		lookup[normalized] = candidates[0][1]
	# Practical aliases from CoL free-text exports
	for alias, code in {
		'us': '7', 'usa': '7', 'uk': 'grb',
		'ivory coast': 'ivo', 'gambia the': 'gam', 'zaire': 'zai',
		'south africa': '27', 'rep south africa': '27',
		'bosnia herzegovina': 'yug-bh', 'antigua barbuda': 'lee-ab',
		'dr congo': 'zai', 'democratic republic of congo': 'zai',
		'north yemen': 'yem-ny', 'south yemen': 'yem-sy'
	}.items():
		# Apply the same spelling rules to aliases as to official place names
		lookup[normalize_area_name(alias)] = code
	# Use the completed lookup for both Base and XR distributions
	return lookup

# Strip diacritics, punctuation, collapse whitespace for fuzzy WGSRPD name matching
def normalize_area_name(value: str) -> str:
	# Separate accents from their base letters before restricting the alphabet
	value = unicodedata.normalize('NFKD', value.strip().lower())
	# Match accented and unaccented spellings without losing letters
	value = ''.join(char for char in value if not unicodedata.combining(char))
	# Treat an ampersand and the word 'and' as equivalent
	value = value.replace('&', ' and ')
	# Keep abbreviations and apostrophized names together
	value = re.sub(r"[\.''`]+", '', value)
	# Treat remaining punctuation as word boundaries and collapse repeated spaces
	return ' '.join(re.sub(r'[^a-z0-9]+', ' ', value).split())

# Identify the exact Base release behind the rolling archive URL
async def col_download_metadata(session, path):
	# Read the key while the downloaded archive is available locally
	with zipfile.ZipFile(path) as archive: key = coldp_dataset_key(archive)
	# The archive timestamp can differ from the release date
	async with session.get(f'https://api.checklistbank.org/dataset/{key}') as response:
		# Do not use an error response as a release citation
		response.raise_for_status()
		# Take the author list and DOI from the same numbered release
		dataset = await response.json()
	# Keep the official citation and its release key together
	return {'clb_dataset_key': key, 'citation': coldp_citation(dataset)}

# Read the top-level ChecklistBank key without parsing the full ColDP metadata file
def coldp_dataset_key(archive):
	# The XR metadata file also contains keys for contributing datasets
	with archive.open('metadata.yaml') as metadata: key = re.search(rb'(?m)^key: ([0-9]+)\r?$', metadata.read(4096))
	# A rolling download URL cannot identify the release on its own
	if not key: raise ValueError('Missing ChecklistBank dataset key in ColDP archive')
	# Match the text key used in download URLs and source state
	return key[1].decode()

# Format the official Base or XR citation with Meso attribution links
def coldp_citation(dataset):
	# Preserve the official authors and version but render only our own HTML in credits
	citation = html.escape(html.unescape(re.sub(r'<[^>]+>', '', dataset['citation'])))
	# Link the DOI assigned to this release rather than the rolling checklist
	doi = html.escape(f"https://doi.org/{dataset['doi']}")
	# Link the DOI already present in the citation instead of appending it twice
	citation = citation.replace(doi, f'<a href="{doi}" class="medium">{doi}</a>')
	# Use the same publisher link for both Base and XR credits
	return f'<a href="https://www.catalogueoflife.org/" class="medium">Catalogue of Life</a>, {citation}'
