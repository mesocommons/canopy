# Import the Index Fungorum API crawl as the fungal name registry.
# Resolve the dated archive under the configured source directory
import os
# Read the registry tables directly without extracting a second copy
import zipfile
# Join and normalize the registry tables in memory
import duckdb

# Use the same workspace and stage flags as the other Canopy sources
from .. import SRC_DIR, TMP_DIR, settings
# Reuse the standard archive and parquet version checks
from ..utils.filehandlers import fetch
# Identify this source in the shared importer log
from ..utils.log import mesologger
# Keep name matching and rank mapping consistent across registries
from ..utils.queries import name_whitespace, find_hybrids, strip_rank_from_name, name_cleanup, build_rank_and_status, validate, write_to_disc

# Use the full ColDP archive. The smaller v2 archive omits the registry and its lineage.
source = {
	# Keep the source key used by Fuse and registry diffs
	'name': 'fungorum',
	# Fetch the hosted crawl rather than the Species Fungorum Plus checklist
	'url': 'https://hosted-datasets.gbif.org/index_fungorum/index_fungorum_coldp.zip',
	# Credit the crawl with its own DOI and leave the release date for Distill
	'citation': 'Kirk, P. (YYYY). Index Fungorum API crawl (P. Kirk, Ed.; Version YYYY-MM-DD). Royal Botanic Gardens, Kew, London, United Kingdom. https://doi.org/10.48580/d38h'
}

# Refresh the hosted Index Fungorum archive and process it when needed.
async def update_fungorum(session):
	# Distinguish the active registry from legacy Species Fungorum Plus
	mesologger.info('############### Starting Index Fungorum update ###############')
	# Keep the module metadata independent of each run's file timestamps
	current = source.copy()
	# Use the hosted ZIP modification date for the normal download and offline checks
	changed = await fetch(session, current)
	# Leave the archive intact on download-only runs
	if not settings.DOWNLOAD_ONLY and (changed or settings.FORCE): process_fungorum(current)
	# Report the selected files even when the existing parquet was reused
	return current

# Prepare Index Fungorum names, relationships and publication details for the backbone.
def process_fungorum(source: dict):
	# Read all three tables from the same dated archive
	path = source.get('local_path') or os.path.join(SRC_DIR, source['latest_download'])
	# Keep the ZIP open until DuckDB has consumed all three member streams
	with zipfile.ZipFile(path) as archive, duckdb.connect(':memory:') as db:
		# Keep any spills in Canopy's data directory
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Treat quotes in the registry and citations as text, not field delimiters
		tsv = dict(delimiter='\t', quotechar='\0', header=True, all_varchar=True)
		# Only NameUsage supplies rows. The raw dump also contains withdrawn and empty records.
		usages = db.read_csv(archive.open('NameUsage.txt'), **tsv)
		# Registry headers encode spaces as _x0020_
		registry = db.read_csv(archive.open('indexfungorum.txt'), **tsv)
		# Name references supply the primary publication year and title
		refs = db.read_csv(archive.open('Reference.txt'), **tsv)
		# Keep all usages until higher ranks and synonyms can inherit their kingdom
		db.execute(f"""
			-- Read the archive once before following parent links
			CREATE TEMP TABLE names AS
			-- Preserve the original values alongside the fields used for matching
			SELECT
				-- Keep numeric identifiers for CoL and MycoBank links
				u.ID::UINTEGER AS id_raw, u.ID::UINTEGER AS fungorum_id,
				-- Preserve word boundaries before cleanup removes nonbreaking spaces
				u.scientificName AS name_raw, regexp_replace(lower(u.scientificName), '{name_whitespace}', ' ', 'g') AS name_clean,
				-- Use the authorship of this usage, not its current name
				u.authorship AS author_raw,
				-- Strip the literal abbreviation in the name before mapping the full ColDP rank
				r.INFRASPECIFIC_x0020_RANK AS rank_raw, u.rank AS usage_rank, NULL::VARCHAR AS rank_clean,
				-- Preserve the registry's kingdom rather than assigning every usage to Fungi
				lower(r.Kingdom_x0020_name) AS kingdom,
				-- Incertae sedis marks an unresolved placement, not a taxon
				nullif(lower(r.Phylum_x0020_name), 'incertae sedis') AS phylum,
				-- Retain a known phylum even when the class is unresolved
				nullif(lower(r.Class_x0020_name), 'incertae sedis') AS class,
				-- Normalize both capitalizations of the unresolved order label
				nullif(lower(r.Order_x0020_name), 'incertae sedis') AS "order",
				-- Do not count unresolved placements as a shared family
				nullif(lower(r.Family_x0020_name), 'incertae sedis') AS family,
				-- The old species column contains the epithet, not the binomial
				lower(r.Genus_x0020_name) AS genus, lower(r.SPECIFIC_x0020_EPITHET) AS species,
				-- Keep the original usage for lineage, synonym links and the final status_raw column
				u.status AS usage_status,
				-- Require explicit acceptance and a registry reference to this same name
				u.status = 'accepted' AND r.CURRENT_x0020_NAME_x0020_RECORD_x0020_NUMBER = u.ID
					-- A rejected name cannot supply a positive vote. Most names have no nomenclatural flag.
					AND u.nameStatus IS DISTINCT FROM 'Nom. rej.' AS confirmed,
				-- Keep the target on the synonym even if the export lacks the target row
				CASE WHEN u.status = 'synonym' THEN u.parentID::UINTEGER END AS accepted_raw,
				-- Only accepted and provisionally accepted usages link to a higher taxon
				CASE WHEN u.status IN ('accepted', 'provisionally accepted') THEN u.parentID::UINTEGER END AS parent_raw,
				-- Take the BHL page ID from the URL path, not an item ID or a viewer fragment
				try_cast(regexp_extract(u.namePublishedInPageLink, '^https?://(?:www[.])?biodiversitylibrary[.]org/page/([0-9]+)(?:$|[?# ])', 1) AS UINTEGER) AS bhl_page,
				-- Use the supplied abbreviation instead of parsing volume and page from the citation
				left(trim(coalesce(r.pubIMIAbbr, p.containerTitle)), 120) AS publication_short,
				-- The primary registry year can survive a missing reference. The secondary year can differ.
				coalesce(p.year, r.YEAR_x0020_OF_x0020_PUBLICATION)::USMALLINT AS year
			-- Start with structured usages so raw-only records cannot seed the backbone
			FROM usages u
			-- Retrieve the lineage of this record, not that of its current name
			LEFT JOIN registry r ON r.RECORD_x0020_NUMBER = u.ID
			-- Follow the explicit name reference and retain usages without a publication
			LEFT JOIN refs p ON p.ID = u.nameReferenceID
		""")
		# Resolve plant and fungal scope before cleaning the retained names
		resolve_kingdoms(db)
		# Record hybrid positions before removing the name's rank marker
		find_hybrids(db, source)
		# Match abbreviations such as trib. and f.sp. as complete words
		strip_rank_from_name(db, source)
		# Use the structured rank for normalization, including higher ranks such as phylum
		db.execute("""
			-- Discard the abbreviation once it has served its purpose in name cleanup
			ALTER TABLE fungorum DROP COLUMN rank_raw;
			-- Expose the full ColDP label under the field the shared rank mapper reads
			ALTER TABLE fungorum RENAME usage_rank TO rank_raw;
		""")
		# Apply the shared spelling rules before matching names across sources
		name_cleanup(db, source)
		# Derive status_clean and both flags from the same voting evidence
		build_rank_and_status(db, source)
		# Preserve the source status even when the name supplies no vote
		db.execute("""
			-- Remove the temporary input to the shared status mapping
			ALTER TABLE fungorum DROP COLUMN status_raw;
			-- Restore the original ColDP status in its original column position
			ALTER TABLE fungorum RENAME usage_status TO status_raw;
		""")
		# Report unusual names before writing the registry
		validate(db, source)
		# Record the dated parquet in the same source state as its archive
		write_to_disc(db, source)

# Resolve kingdoms and build the Fungorum table with synonym links and voting evidence
def resolve_kingdoms(db: duckdb.DuckDBPyConnection):
	# Apply registry exceptions before passing supported kingdoms down the hierarchy
	db.execute("""
		-- Use the registry's lineage to distinguish exceptions from unrelated organisms
		UPDATE names SET kingdom = CASE
			-- Kingdom records lack a separate kingdom label
			WHEN usage_rank = 'kingdom' THEN lower(name_raw)
			-- Follow the fungal placement of Microsporidia used by CoL and NCBI
			WHEN kingdom = 'protozoa' AND phylum = 'microsporidia' THEN 'fungi'
			-- The Microsporidia phylum (99056) exists only in the raw registry
			WHEN kingdom IS NULL AND parent_raw = 99056 THEN 'fungi'
			-- The registry lists some fossil vascular plants under Pteridophyta
			WHEN kingdom = 'pteridophyta' AND phylum = 'fossil pteridophyta' THEN 'plantae'
			-- Require evidence of green algae rather than accepting the broad Algae label
			WHEN kingdom = 'algae' AND phylum = 'fossil chlorophyta' THEN 'plantae'
			-- Preserve explicit classifications even when a parent disagrees
			ELSE kingdom END;
		-- Only accepted usages can pass their kingdom down the hierarchy
		WITH RECURSIVE lineage AS (
			-- Start at every supported placement, including branches with missing ancestors
			SELECT id_raw, kingdom FROM names
			-- Bare names and synonyms cannot establish a placement
			WHERE kingdom IN ('fungi', 'plantae') AND usage_status IN ('accepted', 'provisionally accepted')
			UNION ALL
			-- Follow only hierarchical links, never synonym targets
			SELECT c.id_raw, p.kingdom FROM names c JOIN lineage p ON c.parent_raw = p.id_raw
			-- Stop at explicit kingdoms so each branch has a single source
			WHERE c.kingdom IS NULL
		)
		-- Inherit from a parent or accepted target without changing either relationship
		UPDATE names n SET kingdom = p.kingdom FROM lineage p
		-- Fill gaps only, including synonyms whose target needed the ancestry walk
		WHERE n.kingdom IS NULL AND coalesce(n.parent_raw, n.accepted_raw) = p.id_raw;
		-- Keep the source table expected by the shared cleanup steps
		CREATE TABLE fungorum AS
		-- Exclude unresolved and out-of-scope usages before collecting synonym IDs
		WITH scoped AS (SELECT * FROM names WHERE kingdom IN ('fungi', 'plantae')),
		-- Group incoming synonyms once per target to preserve one row per usage
		links AS (
			-- Keep the same string IDs and relationship types as the other registries
			SELECT accepted_raw, list(struct_pack(id := id_raw::VARCHAR, type := usage_status) ORDER BY id_raw) AS synonyms
			-- Only synonyms have an accepted-name target
			FROM scoped WHERE accepted_raw IS NOT NULL GROUP BY accepted_raw
		)
		-- Keep the confirmation check local to the processor
		SELECT n.* EXCLUDE (confirmed), links.synonyms,
			-- Withhold unsupported fungal votes without changing synonym or plant status
			CASE WHEN n.kingdom = 'plantae' OR n.usage_status = 'synonym' OR n.confirmed THEN n.usage_status END AS status_raw
		-- Retain names without synonyms as well as the targets of synonym links
		FROM scoped n LEFT JOIN links ON links.accepted_raw = n.id_raw
	""")
