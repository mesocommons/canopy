#
#			Mycobank
#			Especially for higher fungal ranks that are not in Index/Species Fungorum
#	
#			MycoBank is an on-line database aimed as a service to the mycological and scientific community by documenting 
# 			mycological nomenclatural novelties (new names and combinations) and associated data. 
# 			Westerijk Fungal Biodiversity Institute.
#

source = {
    "name": "mycobank",
    "url": "https://www.mycobank.org/Images/MBList.zip",
	"citation": '<a href="https://www.uu.nl/en/research/life-sciences/facilities/facilities-for-organism-research/westerdijk-fungal-biodiversity-institute" class="medium">Mycobank</a> Crous, P.W., Gams, W., Stalpers, J.A., Robert, V., Stegehuis, G., & Bensch, K. MycoBank Database Version YYYY-MM-DD. Westerdijk Fungal Biodiversity Institute, Utrecht, Netherlands. <a href="https://www.mycobank.org" class="medium">https://www.mycobank.org</a>'
}

# Internal
from ..utils.log import mesologger
from .. import SRC_DIR, TMP_DIR, settings

# File handling
import zipfile
from ..utils.filehandlers import fetch

# DB
import duckdb
from ..utils.queries import name_cleanup, find_hybrids, build_rank_and_status, validate, write_to_disc

# Main function called as asyncio Task from run.py
async def update_mycobank(session):
	mesologger.info(f"############### Updating Mycobank ###############")
	update_available = await fetch(session, source)
	# See if we have an update and if yes process it
	if (update_available or settings.FORCE) and not settings.DOWNLOAD_ONLY: process_mycobank(source)
	# Return the source dict containing processing outcomes
	return source

# Prepare fungal names and derive taxonomic votes from MycoBank relationships
def process_mycobank(source: dict):
	# Load zipfile and duckdb
	with duckdb.connect(':memory:') as db:
		# Route DuckDB spill files to canopy temp directory
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Extract the single ... *checks notes* ... Excel file
		# Resolve local source path (already ensured by fetch in S3 mode)
		source_path = source.get('local_path') or f"{SRC_DIR}/{source['latest_download']}"
		zipfile.ZipFile(source_path).extractall(TMP_DIR) 
		mesologger.info(f"Unzipped Mycobank xlsx to {TMP_DIR}")
		# Apply the same fungal scope to the name records and the parent lookup
		db.execute(f"""
			CREATE TABLE mb_raw AS SELECT * FROM read_xlsx('{TMP_DIR}/MBList.xlsx')
			WHERE CASE
				-- Kingdom records can have a missing or misleading classification path
				WHEN "Rank" = 'regn.' THEN "Taxon name" = 'Fungi'
				-- Include the Microsporidia root, whose own path lists only Protozoa
				WHEN "MycoBank #" = '99056' THEN TRUE
				-- Follow the fungal placement of Microsporidia used by the Fungorum processor
				WHEN split_part(Classification, ', ', 1) = 'Protozoa' THEN split_part(Classification, ', ', 2) = 'Microsporidia'
				-- Require an explicit fungal root for all other records
				ELSE split_part(Classification, ', ', 1) = 'Fungi'
			END;
		""")
		mesologger.info(f"{TMP_DIR}/MBList.xlsx ingested")
		# Copy to actual table
		db.execute(f"""
			CREATE TABLE mycobank AS SELECT 
				-- Use the public MycoBank number rather than the spreadsheet row ID
				"MycoBank #" AS id_raw,
				-- Expose the normalized kingdom for every retained name
				'fungi' AS kingdom,
			 	lower("Taxon name") AS name_clean,
				-- abbreviated authors align better with IPNI/WCVP/POWO for consensus. 95% populated
			 	"Authors (abbreviated)" AS author_raw,
				-- 35 raw rank values -> 23 clean. species ~403k, variety ~55k, form ~24k
			 	"Rank" AS rank_raw,
				-- extracted from free-text year field, 92% populated
			 	CAST(NULLIF(regexp_extract("Year of effective publication", '\\d{{4}}', 0),'') AS USMALLINT) AS year,
				-- Keep nomenclatural status out of the shared acceptance mapping
				"Name status" AS name_status,
				-- same as id_raw, used for cross-linking with Fungorum/CoL
			 	"MycoBank #" AS fungorum_id
			FROM mb_raw
		""")
		mesologger.info(f"Loaded {db.execute('SELECT COUNT(*) FROM ' + source['name']).fetchone()[0]:,} fungi from { source['name'] }")	
		# Match parent names before cleanup changes their spelling
		resolve_parents(db)
		# db.sql("SUMMARIZE mb_raw").show(max_rows=100)
		# db.sql("SELECT Classification FROM mb_raw").show(max_rows=100)
		# db.sql(f"""SELECT DISTINCT "Classification", COUNT("Classification") FROM mb_raw GROUP BY "Classification" ORDER BY COUNT("Classification") DESC""").show(max_rows=30)
		# db.sql(f"""SELECT DISTINCT "Rank", COUNT("Rank") FROM mb_raw GROUP BY "Rank" ORDER BY COUNT("Rank") DESC""").show(max_rows=30)
		# TODO: Check what those hybrids are
		find_hybrids(db,source)
		# Generic cleanup
		name_cleanup(db,source)
		# Normalize ranks before checking current names for ambiguity
		build_rank_and_status(db,source)
		# Validate the relationships once for both synonym lists and voting
		build_synonyms(db)
		# Require more evidence for acceptance than for a synonym link
		resolve_acceptance(db)
		# Final validation
		validate(db,source)
		# Write to disc
		write_to_disc(db,source)
		# db.sql(f"SELECT * FROM mycobank").show(max_rows=200)

# Resolve immediate parents from the last Classification segment without skipping intermediary ranks
def resolve_parents(db: duckdb.DuckDBPyConnection):
	# Leave the parent unknown when no path matches
	db.execute("""
		ALTER TABLE mycobank ADD COLUMN parent_raw VARCHAR;
		-- Resolve each spreadsheet row before choosing one parent per MycoBank number
		CREATE TEMP TABLE mycobank_parent_lookup AS
		WITH children AS (
			-- Keep the spreadsheet row ID only for deterministic lookup within duplicate MycoBank numbers
			SELECT
				"ID" AS link_id,
				"MycoBank #" AS child_id,
				"Taxon name" AS child_name,
				Classification AS classification_raw,
				string_split(Classification, ', ')[array_length(string_split(Classification, ', '))] AS parent_name
			FROM mb_raw
			WHERE Classification IS NOT NULL
			AND trim(Classification) NOT IN ('', '-', '?')
		),
		candidates AS (
			-- Match the immediate parent name back to the source table and require path containment for ambiguity control
			SELECT
				c.link_id,
				c.child_id,
				p."MycoBank #" AS parent_id,
				p.Classification AS parent_classification
			FROM children c
			JOIN mb_raw p ON p."Taxon name" = c.parent_name
			WHERE p.Classification IS NOT NULL
			AND trim(p.Classification) NOT IN ('', '-', '?')
			AND starts_with(c.classification_raw, p.Classification)
			AND p."MycoBank #" != c.child_id
		),
		ranked_links AS (
			-- Prefer the deepest matching parent path for homonyms
			SELECT *, row_number() OVER (PARTITION BY link_id ORDER BY length(parent_classification) DESC, parent_id) AS link_rank
			FROM candidates
		),
		ranked_children AS (
			-- Keep one stable parent per MycoBank number because the source has a handful of duplicate numbers
			SELECT *, row_number() OVER (PARTITION BY child_id ORDER BY TRY_CAST(link_id AS UINTEGER), length(parent_classification) DESC, parent_id) AS child_rank
			FROM ranked_links
			WHERE link_rank = 1
		)
		SELECT child_id, parent_id
		FROM ranked_children
		WHERE child_rank = 1;
		-- Keep the immediate parent for the species and genus checks below
		UPDATE mycobank
		SET parent_raw = mpl.parent_id
		FROM mycobank_parent_lookup mpl
		WHERE mycobank.id_raw = mpl.child_id;
	""")
	# Log parent coverage for source-shape drift detection
	mesologger.info(f"Resolved {db.execute('SELECT COUNT(parent_raw) FROM mycobank').fetchone()[0]:,} MycoBank parent links")

# Build reciprocal taxonomic synonym lists and retain the evidence needed for acceptance
def build_synonyms(db: duckdb.DuckDBPyConnection):
	# Keep current names without lists because they can still establish a genus or a child species
	db.execute("""
		CREATE TEMP TABLE mb_current AS
		-- Exclude ambiguous numbers before matching either end of a relationship
		WITH unique_names AS (
			SELECT id_raw, name_clean, rank_clean, rank_raw, parent_raw FROM mycobank
			QUALIFY count(*) OVER (PARTITION BY id_raw) = 1
		),
		-- Use the spreadsheet's original spelling to check the synonymy text
		names AS (
			SELECT m.*, r."Taxon name" AS spelling,
				-- The current number comes from the first MycoBank reference in Synonymy
				r."Current MycoBank #" AS current_id, r.Synonymy
			FROM unique_names m JOIN mb_raw r ON r."MycoBank #" = m.id_raw
			-- Exclude spelling variants and invalid names on both sides
			WHERE r."Name status" = 'Legitimate'
		),
		-- Identify ambiguous current names within each normalized rank
		targets AS (
			SELECT *, count(*) OVER (PARTITION BY name_clean, rank_clean) AS name_count
			FROM names WHERE id_raw = current_id
		),
		-- Distinguish taxonomic synonyms from basionyms and obligate synonyms
		pairs AS (
			SELECT t.id_raw, s.id_raw AS synonym_id, s.parent_raw = t.parent_raw AS same_parent,
				-- Only the explicit taxonomic section supplies synonym votes
				contains(split_part(t.Synonymy, 'Taxonomic synonyms:', 2), '[MB#' || s.id_raw || ']') AS taxonomic,
				-- Earlier references can support a species vote but cannot establish one alone
				contains(split_part(t.Synonymy, 'Taxonomic synonyms:', 1), '[MB#' || s.id_raw || ']') AS nomenclatural
			-- Require a distinct name of the same rank that points back to this target
			FROM targets t JOIN names s ON s.current_id = t.id_raw
			WHERE t.name_count = 1 AND s.name_clean <> t.name_clean AND s.rank_raw = t.rank_raw
			-- Check the current name directly because the spreadsheet lookup can return the wrong spelling
			AND starts_with(t.Synonymy, 'Current name: ' || t.spelling || ' ')
			-- Both records must report the same treatment
			AND s.Synonymy = t.Synonymy
		),
		-- Keep one ordered list per target, independent of its own acceptance
		links AS (
			SELECT id_raw, list(struct_pack(id := synonym_id, type := 'synonym') ORDER BY synonym_id::UINTEGER) FILTER (WHERE taxonomic) AS synonyms,
				-- Require a synonym in the same genus or separate nomenclatural evidence for species
				bool_or((taxonomic AND same_parent) OR nomenclatural) AS supported
			FROM pairs GROUP BY id_raw
		)
		-- Keep the spreadsheet text out of the processed table
		SELECT t.id_raw, t.rank_raw, t.spelling, t.parent_raw, t.name_count, l.synonyms, l.supported
		FROM targets t LEFT JOIN links l USING (id_raw);
	""")

# Vote only for supported species and genera, and for the synonyms in validated lists
def resolve_acceptance(db: duckdb.DuckDBPyConnection):
	# Restore the source status and derive both flags from the same taxonomic evidence
	db.execute("""
		ALTER TABLE mycobank RENAME name_status TO status_raw;
		CREATE OR REPLACE TABLE mycobank AS
		WITH votes AS (
			-- A current name needs explicit taxonomic synonyms before it can vote
			SELECT t.id_raw, 'accepted' AS status_clean FROM mb_current t
			-- Check the species against its immediate current genus
			LEFT JOIN mb_current p ON p.id_raw = t.parent_raw
			WHERE t.synonyms IS NOT NULL AND (
				-- Require an unambiguous genus that matches the binomial
				(t.rank_raw = 'sp.' AND t.supported AND p.rank_raw = 'gen.' AND p.name_count = 1
					AND p.spelling = split_part(t.spelling, ' ', 1))
				-- A genus must have at least one legitimate current species
				OR (t.rank_raw = 'gen.' AND EXISTS (
					SELECT 1 FROM mb_current c WHERE c.parent_raw = t.id_raw AND c.rank_raw = 'sp.'
				))
			)
			UNION ALL
			-- A synonym can vote even if its target lacks enough evidence for acceptance
			SELECT unnest(synonyms).id AS id_raw, 'synonym' AS status_clean FROM mb_current
		)
		-- Leave both flags NULL when MycoBank supplies no taxonomic vote
		SELECT m.*, v.status_clean, v.status_clean = 'synonym' AS synonym, v.status_clean = 'accepted' AS accepted, t.synonyms
		FROM mycobank m LEFT JOIN votes v USING (id_raw)
		-- Attach lists only to the current names that supplied them
		LEFT JOIN mb_current t USING (id_raw);
	""")
