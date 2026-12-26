# The frozen August 2023 GBIF Backbone supplies historical names and distributions.
# Its numeric identifiers are distinct from the XR usage IDs in gbif.py.
# Keep legacy status and classification for reference, not for Meso acceptance votes.
# The archive combines checklists, Plazi treatments and molecular records from iBOL and UNITE.
# Source composition: https://data-blog.gbif.org/post/gbif-backbone-taxonomy/

source = {
	"name": "gbif_legacy",
	"url": "https://hosted-datasets.gbif.org/datasets/backbone/current/backbone.zip",
	"citation": '<a href="https://www.gbif.org" class="medium">GBIF</a>, Döring, M. (YYYY). GBIF Backbone Taxonomy. Version YYYY-MM-DD. GBIF Secretariat, Copenhagen, DK. <a href="https://doi.org/10.15468/39omei" class="medium">https://doi.org/10.15468/39omei</a>'
}

# Internal
from ..utils.log import mesologger
from .. import SRC_DIR, TMP_DIR, settings

# File handling
import zipfile
from ..utils.filehandlers import fetch

# DB
import duckdb
from ..utils.queries import strip_author_from_name, name_cleanup, find_hybrids, build_rank_and_status, validate, write_to_disc, language_mappings

# Reuse the processed Backbone while the archive timestamp stays unchanged.
async def update_gbif_legacy(session):
	# Distinguish the frozen archive from the preceding GBIF XR update
	mesologger.info("############### Starting GBIF Legacy Update ###############")
	# The standard timestamp check avoids rebuilding an unchanged Backbone
	update_available = await fetch(session, source)
	# Leave ZIP processing to the cruncher on download-only runs
	if (update_available or settings.FORCE) and not settings.DOWNLOAD_ONLY: process_gbif_legacy(source)
	# Include the cached parquet in the release even when no rebuild was necessary
	return source

# Extract plant and fungal records from the frozen Backbone archive.
def process_gbif_legacy(source: dict):
	# Resolve local source path (already ensured by fetch in S3 mode)
	source_path = source.get('local_path') or f"{SRC_DIR}/{source['latest_download']}"
	# Keep the archive open while DuckDB reads the three extensions and the taxon table
	with zipfile.ZipFile(source_path, 'r') as zip, duckdb.connect(':memory:') as db:
		# Route DuckDB spill files to canopy temp directory
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Taxon IDs link names to the distribution and vernacular extensions
		taxa_tsv = db.read_csv(zip.open('Taxon.tsv'), parallel=True, ignore_errors=True)
		# Keep establishment evidence separate from the geographic codes
		distribution_tsv = db.read_csv(zip.open('Distribution.tsv'), parallel=True, ignore_errors=True)
		# Description.tsv also contains source-specific elevation, habit and native range records.
		# The legacy parquet does not yet include these fields or the free-text treatments.
		description_tsv = db.read_csv(zip.open('Description.tsv'), parallel=True)
		# Mark the start of the plant and fungal projection
		mesologger.info("Unpacked gbif_legacy archive")
		# Restrict enrichment to the kingdoms in the Meso backbone
		db.execute(f"""
			CREATE TABLE gbif_legacy AS SELECT
				-- GBIF backbone taxon ID, ~2.98M rows after kingdom filter
				CAST(taxonID AS UINTEGER) AS id_raw,
				-- The scientific name still includes authorship at this stage
				lower(scientificName) AS name_clean,
				-- Unlike ColDP, the Backbone has separate hierarchy and synonym fields
				CAST(parentNameUsageID AS UINTEGER) AS parent_raw,
				-- Keep the accepted target separate from the hierarchy parent
				CAST(acceptedNameUsageID AS UINTEGER) AS accepted_raw,
				-- Match the full authorship before separating its publication year
				scientificNameAuthorship AS author_raw,
				taxonRank AS rank_raw,
				-- Preserve the original classification for comparisons with current sources
				lower(kingdom) AS kingdom,
				lower(phylum) AS phylum,
				lower(class) AS class,
				lower("order") AS "order",
				lower(family) AS family,
				lower(genus) AS genus,
				-- Preserve the source status alongside the normalized flags
				taxonomicStatus AS status_raw,
			FROM taxa_tsv t
			WHERE kingdom IN ('Plantae','Fungi')
		""")
		# Record the size of the scoped dataset before name cleanup
		mesologger.info(f"Loaded {db.execute('SELECT COUNT(*) FROM ' + source['name']).fetchone()[0]:,} plants & fungi from {source['name']}")
		# Only explicit native establishment contributes to native_to.
		# Neither legacy distribution query filters occurrenceStatus.
		db.execute("""
			ALTER TABLE gbif_legacy ADD COLUMN IF NOT EXISTS native_to VARCHAR[];
			WITH habitats AS (SELECT taxonID, list_distinct(array_agg(
				CASE 
					-- strip tdwg: prefix and -oo country suffix
					WHEN lower(locationID) LIKE 'tdwg:%' THEN replace(replace(lower(locationID), 'tdwg:', ''),'-oo','')
					-- bare 2-letter ISO country codes
					WHEN length(countryCode) = 2 THEN lower(countryCode)
					ELSE NULL
				END)) AS locations
				FROM distribution_tsv WHERE establishmentMeans = 'native' GROUP BY taxonID 
			)
			UPDATE gbif_legacy SET native_to = h.locations FROM habitats h WHERE gbif_legacy.id_raw = h.taxonID;
		""")
		# Count taxa with native records, including records without a usable location code
		mesologger.info(f"Added native habitats to {db.execute('SELECT COUNT(*) FROM ' + source['name'] + ' WHERE native_to IS NOT NULL;').fetchone()[0]:,} {source['name']} rows")
		# Include introduced and unspecified establishment records in the broader region list
		db.execute("""
			ALTER TABLE gbif_legacy ADD COLUMN IF NOT EXISTS regions VARCHAR[];
			WITH habitats AS (SELECT taxonID, list_distinct(array_agg(
				CASE 
					WHEN lower(locationID) LIKE 'tdwg:%' THEN replace(replace(lower(locationID), 'tdwg:', ''),'-oo','')
					WHEN length(countryCode) = 2 THEN lower(countryCode)
					ELSE NULL
				END)) AS locations
				FROM distribution_tsv GROUP BY taxonID 
			)
			UPDATE gbif_legacy SET regions = h.locations FROM habitats h WHERE gbif_legacy.id_raw = h.taxonID;
		""")
		# Report general distribution coverage separately from native records
		mesologger.info(f"Added regions to {db.execute('SELECT COUNT(*) FROM ' + source['name'] + ' WHERE regions IS NOT NULL;').fetchone()[0]:,} {source['name']} rows")
		# Match the complete embedded authorship while it still includes the year
		strip_author_from_name(db, source)
		# GBIF appends year to author like "L., 1753" — split into year column (~4% populated)
		db.execute(f"""
			ALTER TABLE gbif_legacy ADD COLUMN IF NOT EXISTS year USMALLINT;
			UPDATE gbif_legacy SET
				author_raw = regexp_replace(author_raw, ', [0-9]{{4}}$', ''),
				year = regexp_extract(author_raw, ', ([0-9]{{4}})$', 1)
			WHERE regexp_matches(author_raw, '.*?, [0-9]{{4}}$')
		""")
		# Attach common names by numeric ID, not by potentially ambiguous scientific name
		gbif_legacy_vernacular(zip, db)
		# Keep rank and status comparable with the other processed sources
		build_rank_and_status(db, source)
		# Record hybrid markers before cleanup removes non-Latin symbols
		find_hybrids(db, source)
		# Normalize the remaining name for comparison across sources
		name_cleanup(db, source)
		# Report malformed names before saving the frozen dataset
		validate(db, source)
		# Keep the legacy parquet separate from the active GBIF release
		write_to_disc(db, source)

# Group language-tagged common names by legacy taxon ID
def gbif_legacy_vernacular(zip: zipfile.ZipFile, db: duckdb.DuckDBPyConnection):
	# Use names from the same archive as the numeric taxon IDs
	vernacular_tsv = db.read_csv(zip.open('VernacularName.tsv'), parallel=True)
	# Store all names in one list so multiple languages do not duplicate taxon rows
	db.execute(f"""
		ALTER TABLE gbif_legacy ADD COLUMN IF NOT EXISTS vernacular VARCHAR[];
		-- Map known language codes and retain the original code when no mapping exists
		WITH mapping_values AS (SELECT * FROM (VALUES {language_mappings}) AS t(lang3, lang2)),
		-- Publishers separate multiple names with commas, semicolons or colons
		names AS (
			SELECT v.taxonId, COALESCE(mv.lang2, v.language) as iso_lang, unnest(split(regexp_replace(v.vernacularName,'[;:]', ',', 'g'),',')) AS name
			FROM vernacular_tsv v LEFT JOIN mapping_values mv ON v.language = mv.lang3
			-- only keep names for taxa in our filtered plantae/fungi set
			WHERE EXISTS (SELECT 1 FROM gbif_legacy g WHERE g.id_raw = v.taxonId))
		-- Only names with a language code can enter the shared lang:name format
		UPDATE gbif_legacy g SET vernacular = (
			SELECT array_agg(n.iso_lang || ':' || n.name)
			FROM names n WHERE g.id_raw = n.taxonId AND n.iso_lang IS NOT NULL GROUP BY n.taxonId
		);
	""")
	# Report vernacular coverage in the same format as Base and XR
	count = db.execute("SELECT COUNT(*) FROM gbif_legacy WHERE vernacular IS NOT NULL AND len(vernacular) > 0").fetchall()[0][0]
	# Log the number of entries with vernacular names
	mesologger.info(f"Added vernacular names to {count:,} gbif_legacy entries")
	# Show the longest name lists only for verbose diagnostics
	if settings.VERBOSE: db.sql("SELECT id_raw, name_clean, vernacular FROM gbif_legacy WHERE vernacular IS NOT NULL ORDER BY len(vernacular) DESC").show(max_rows=100)
