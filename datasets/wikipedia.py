# Cache English taxon introductions from the Wikipedia Action API
from ..utils.log import mesologger
import os, requests, time
# Use Canopy's release and cache directories for both standalone and pipeline runs
from .. import settings, API_DATA_DIR, RELEASES_DIR, TMP_DIR
from ..utils.filehandlers import get_latest_release, get_file
# Resolve release and cache paths through the same local or S3 backend
from ..utils.s3 import storage
# Pass groups of titles from DuckDB to the downloader as Arrow arrays
import duckdb, pyarrow

# Build or refresh the taxon abstract cache for the selected Canopy release
def update_wikipedia(release=None):
	mesologger.info(f"Updating local copy of Wikipedia data")
	# Standalone --apis runs have no release from Fuse
	if not release:
		# Look for the latest Canopy release, not the wrapper's distilled staging files
		release = get_latest_release(RELEASES_DIR)
		# Leave the cache untouched if no release supplies candidate titles
		if not release:
			mesologger.warning(f"No release candidate found, aborting")
			return
		# Identify the release that supplied the titles for this refresh
		else: mesologger.warning(f"No release provided, falling back on latest staging release {release['version']}")
	# Keep intermediate tables in memory until the cache is ready to write
	with duckdb.connect(':memory:') as db:
		# Route DuckDB spill files to canopy temp directory
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Configure DuckDB S3 settings when reading/writing parquet in object storage
		if storage.is_s3(): storage.configure_duckdb(db)
		# Use the initial build only when the selected backend has no cache
		if not storage.exists(os.path.join(API_DATA_DIR, f"wikipedia_abstracts.parquet")):
			mesologger.info(f"No Wikipedia abstracts found, building dataset from scratch")
			# Seed the cache from all accepted taxa
			build_abstracts(release,db)
		# Reuse previous downloads and check times on subsequent runs
		else:
			mesologger.info(f"Updating existing wikidata abstracts")
			# Limit downloads to the next group of eligible titles
			build_abstracts(release,db,True)

# Populate a new cache or reconcile existing entries with the accepted taxa before downloading
def build_abstracts(release: dict, db: duckdb.DuckDBPyConnection, update_only: bool=False):
	# Read titles and Wikidata IDs from the same fused release
	meso_parquet = db.read_parquet(storage.parquet_url(os.path.join(RELEASES_DIR, f"{release['version']}/{release['version']}.parquet")))
	# Let the UDF return NULL directly so SQL NULLIF cannot trigger a second download
	db.create_function('download_abstracts',download_abstracts,['VARCHAR'],'VARCHAR',type='arrow',side_effects=True,null_handling='special')
	# Start from the release if a full build was requested or the cache is no longer available
	if not update_only or not storage.exists(os.path.join(API_DATA_DIR, f"wikipedia_abstracts.parquet")):
		# Keep accepted taxa without English titles so later releases can supply them
		db.execute(f"""CREATE TABLE wikipedia_abstracts AS SELECT id_meso, name_consensus, wikidata_id, wikipedia_page AS en_page_title FROM meso_parquet WHERE accepted;""")
		# Report all candidates separately from the number of available extracts
		mesologger.info(f"Loaded {db.execute("SELECT COUNT(*) FROM wikipedia_abstracts").fetchone()[0]:,} candidates from release {release['version']}.parquet into new table")
		# Populate all available titles on the initial build except in debug mode
		db.execute(f"""
			-- Store the introduction separately from the release title
			ALTER TABLE wikipedia_abstracts ADD COLUMN IF NOT EXISTS abstract VARCHAR;
			-- Distinguish unchecked titles from requests that returned no text
			ALTER TABLE wikipedia_abstracts ADD COLUMN IF NOT EXISTS last_checked TIMESTAMPTZ;
			UPDATE wikipedia_abstracts SET
				-- Trim the request title without changing the stored release title
				abstract = download_abstracts(trim(en_page_title)),
				-- Apply the refresh interval even when Wikipedia returns no extract
				last_checked = transaction_timestamp()
			-- Leave taxa without a title unchecked
			WHERE en_page_title IS NOT NULL
			{ 'LIMIT 100' if settings.DEBUG else '' };
		""")
		# Count stored extracts rather than attempted lookups
		by_id_count = db.execute("SELECT COUNT(*) FROM wikipedia_abstracts WHERE abstract IS NOT NULL").fetchall()[0][0]
		mesologger.info(f"Downloaded {by_id_count:,} abstracts by en_page_title")
		mesologger.info(f"Fresh download via Wikipedia API complete, {by_id_count:,} abstracts found")
	# Keep cached entries even when the current release no longer accepts the taxon
	else:
		# Load the previous extracts and their check times from the active backend
		wikipedia_parquet = db.read_parquet(storage.parquet_url(os.path.join(API_DATA_DIR, f"wikipedia_abstracts.parquet")))
		# Update a working copy before replacing the parquet
		db.execute(f"""CREATE TABLE wikipedia_abstracts AS SELECT * FROM wikipedia_parquet;""")
		# Record the starting size to distinguish inserted IDs from title changes
		existing_rowcount = db.execute("SELECT COUNT(*) FROM wikipedia_abstracts").fetchone()[0]
		mesologger.info(f"Loaded {existing_rowcount:,} rows from existing wikipedia_abstracts.parquet")
		# Use one candidate per Wikidata ID so duplicate taxa cannot multiply cache inserts
		db.execute(f"""
			-- ANY_VALUE keeps a non-null title when only some accepted rows have one
			CREATE TABLE meso AS SELECT ANY_VALUE(id_meso) AS id_meso, ANY_VALUE(name_consensus) AS name_consensus, wikidata_id, ANY_VALUE(wikipedia_page) AS en_page_title
			FROM meso_parquet WHERE accepted GROUP BY wikidata_id;""")
		# Reconcile the entire cache before applying the download limit
		db.execute(f"""
			-- Older caches predate the consensus name column
			ALTER TABLE wikipedia_abstracts ADD COLUMN IF NOT EXISTS name_consensus VARCHAR;
			-- Fill gaps without overwriting names already stored in the cache
			UPDATE wikipedia_abstracts SET name_consensus = m.name_consensus FROM meso m WHERE wikipedia_abstracts.name_consensus IS NULL AND wikipedia_abstracts.wikidata_id = m.wikidata_id;
			-- Existing IDs bypass the insert below, even when they gain their first English title
			UPDATE wikipedia_abstracts AS w
			-- Keep the previous abstract until the refresh reaches this row
			SET en_page_title = m.en_page_title,
				-- Give changed titles the same priority as unchecked titles
				last_checked = NULL
			FROM meso m
			-- Match by Wikidata ID because Meso UUIDs can change between releases
			WHERE w.wikidata_id = m.wikidata_id
				-- A missing release title does not prove that Wikipedia deleted the article
				AND m.en_page_title IS NOT NULL
				-- Include previously NULL titles without resetting unchanged rows
				AND w.en_page_title IS DISTINCT FROM m.en_page_title;
			-- Leave new IDs unchecked until an English title is available for download
			INSERT INTO wikipedia_abstracts BY NAME SELECT id_meso, name_consensus, wikidata_id, en_page_title
			-- Exclude NULL IDs from both sides so NOT IN can identify new candidates
			FROM meso m WHERE m.wikidata_id IS NOT NULL AND m.wikidata_id NOT IN (SELECT wikidata_id FROM wikipedia_abstracts WHERE wikidata_id IS NOT NULL);
		""")
		# Only new IDs increase the number of cache rows
		updated_rowcount = db.execute("SELECT COUNT(*) FROM wikipedia_abstracts").fetchone()[0]
		mesologger.info(f"Added {int(updated_rowcount-existing_rowcount):,} additional candidates by ID")
		# Measure net growth in stored abstracts independently of the candidate count
		current_count = db.execute("SELECT COUNT(*) FROM wikipedia_abstracts WHERE abstract IS NOT NULL;").fetchone()[0]
		# Limit routine refreshes so one stale cohort cannot dominate runtime
		refresh_limit = 100 if settings.DEBUG else 20000
		# Select the limited set of rows before calling Wikipedia
		db.execute(f"""
			UPDATE wikipedia_abstracts SET
				-- Use the nullable result directly to avoid a second API lookup
				abstract = download_abstracts(en_page_title),
				-- Delay rechecks of missing pages as well as successful downloads
				last_checked = transaction_timestamp()
			-- Limit individual cache rows even when several share a Wikidata ID
			WHERE rowid IN (
				SELECT rowid
				FROM wikipedia_abstracts
				-- Skip untitled rows and titles checked within the past two weeks
				WHERE en_page_title IS NOT NULL AND (last_checked IS NULL OR last_checked < transaction_timestamp() - INTERVAL '2 weeks')
				-- Check new and changed titles first, then the oldest rows, breaking ties at random
				ORDER BY last_checked NULLS FIRST, random()
				LIMIT {refresh_limit}
			);
		""")
		# Count all available abstracts after the refresh, not just this batch
		by_id_count = db.execute("SELECT COUNT(*) FROM wikipedia_abstracts WHERE abstract IS NOT NULL").fetchall()[0][0]
		# New extracts increase the count and lost extracts reduce it
		differential = int(by_id_count-current_count)
		# Report a gain only when the cache contains more abstracts than before
		if differential > 0: mesologger.info(f"Downloaded {differential:,} new or updated abstracts by en_page_title")
		mesologger.info(f"Update via Wikipedia API complete, we currently have {by_id_count:,} abstracts")
	# Show a cache sample only for verbose diagnostics
	if settings.VERBOSE: db.sql("SELECT * FROM wikipedia_abstracts").show(max_rows=100)
	# Keep the cache independent of release versions so later runs can reuse it
	filename = os.path.join(API_DATA_DIR, f"wikipedia_abstracts")
	# Use the same storage backend that supplied the input cache
	output_path = storage.parquet_url(filename + '.parquet')
	# Persist the extracts for Distill and the check times for the next refresh
	db.execute(f"COPY wikipedia_abstracts TO '{output_path}' (FORMAT PARQUET)")
	mesologger.info(f"Saved Wikipedia abstracts file to {output_path}")
	# Optionally export a local TSV for inspection
	if settings.CSV: db.sql(f"SELECT * FROM wikipedia_abstracts").write_csv(filename + '.tsv',sep='\t')

# Track title inputs across Arrow batches, including titles with no extract
abstract_count = 0

# Fetch English introductions and return one nullable result per input title
def download_abstracts(scalars: pyarrow.StringArray):
	# Share progress across calls because DuckDB controls the Arrow batch size
	global abstract_count
	# Limit each request to the number of introductions the extracts API can return
	batch_size = 20
	# Retain the input order so DuckDB can assign each result to the correct row
	pageset = scalars.to_pylist()
	# Index extracts by title because Wikipedia can return pages in a different order
	results = {}
	# Reuse HTTP connections for all requests in this Arrow batch
	session = requests.Session()
	# Identify the importer and provide a contact address for Wikimedia operators
	headers = {
		'User-Agent': 'Canopy Taxonomy Pipeline/1.0 (opensource@meso.cloud)'
	}
	# Allow anonymous requests when no Wikimedia token is configured
	if settings.WIKIDATA_TOKEN: headers['Authorization'] = settings.WIKIDATA_TOKEN
	# Send the same identification on every request and retry
	session.headers.update(headers)
	# Split the Arrow input into requests that fit the API limit
	for i in range(0, len(pageset), batch_size):
		# Space successive requests within this Arrow batch to reduce load on Wikipedia
		if i > 0: time.sleep(0.2)
		# Include the final group even when fewer than 20 titles remain
		batch = pageset[i:i+batch_size]
		# Request plain text introductions and let Wikipedia resolve redirected titles
		url = f"https://en.wikipedia.org/w/api.php?action=query&prop=extracts&exintro=true&explaintext=true&redirects&titles={'|'.join(batch)}&format=json"
		# Limit attempts separately for each group of titles
		max_retries = 100
		retry_count = 0
		# Start each group with a one-second delay after its first failure
		backoff_time = 1
		# Retry the same titles after any non-200 HTTP response
		while retry_count < max_retries:
			response = session.get(url)
			# A successful response can still report individual pages as missing
			if response.status_code == 200: break
			# Record the actual status because not all failures are rate limits
			mesologger.info(f"Rate limited, backing off for {backoff_time}s")
			mesologger.warning(response.status_code)
			mesologger.info(f"Response {response}")
			# Give the server time to recover before retrying
			time.sleep(backoff_time)
			# Double the delay after each failed attempt
			backoff_time *= 2
			retry_count += 1
		# Inspect the API response for missing pages and title changes
		data = response.json()
		# Report incomplete results because this downloader does not request continuation pages
		if 'continue' in data: mesologger.warning(f"Got continuation warning {data['continue']}")
		# Distinguish a missing query result from a missing article within a valid response
		if 'query' in data and 'pages' in data['query']:
			# Wikipedia returns redirect metadata alongside the page records
			q = data['query']
			pages = q['pages']
			# A normalized title may not match the original spelling used for lookup
			if 'normalized' in q: mesologger.warning(f"WARNING, NORMALIZATION NOT IMPLEMENTED YET { q['normalized'] }")
			# Map each destination back to the last direct source listed for it, not the full chain
			redirects = { r['to']: r['from'] for r in q.get('redirects', []) }
			# Match results by title rather than Wikipedia's numeric page ID
			for page_id, page_info in pages.items():
				title = page_info.get('title')
				# Keep the extract under the title Wikipedia returned
				if title and 'extract' in page_info: results[title] = page_info.get('extract', '')
				# Retain the page metadata so a missing page can be distinguished from a missing extract
				else: mesologger.warning(f"WARNING, TITLE MISSING {page_info}")
				# Make the same extract available under the original redirect title
				if title in redirects: results[redirects[title]] = page_info.get('extract', '')
		# Report the response that left the entire request without page records
		else: mesologger.warning(f"WARNING, QUERY DATA MISSING {data}")
	# Count attempted titles, not HTTP requests or successful extracts
	abstract_count += len(pageset)
	# Show cumulative progress without adding a log line for every Arrow batch
	mesologger.info(f"Downloaded {abstract_count} abstracts", extra={'sameline': True})
	# Restore input order and return NULL for missing or empty extracts
	# Converting empty strings with SQL NULLIF can call the downloader twice
	return [results.get(title) or None for title in pageset]
