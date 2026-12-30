#
# 		Occurrence Geo Data
#
#		The big one: 200GB zipped parquet file but the parquet files are neatly broken down in chunks
#		which we can easily fetch from the zip file and extract.
#
#		TODO: Surface elevation data
#		TODO: Add eventdate as first observation signal alongside BHL first mention
#
# Basics
from ..utils.log import mesologger
import os, io, aiohttp, json
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from itertools import batched
# Internal
from .. import TMP_DIR, GEO_DIR, PROCESSED_DIR, settings
from .gbif import CHECKLIST_KEY
from ..utils.downloader import aria_download
from ..utils.filehandlers import get_file
from ..utils.gzipfilter import resources
# Load shared storage proxy for local/S3 transparent file operations
from ..utils.s3 import storage
# File handling & DB
import duckdb
import zipfile
import polars as pl
# Auth
from aiohttp import BasicAuth
# Default user agent for GBIF
user_agent = 'Meso Plant Database/1.0 (bruno@meso.cloud)'
# URL settings
GBIF_API_HOST = 'https://api.gbif.org/v1/'

# Process a ready export or reuse the rolling baseline until the next run
async def update_occurrences():
	# Only a run with an existing baseline can continue without an export
	file = os.path.join(GEO_DIR, 'occurrences.parquet')
	initial = not storage.exists(file)
	# Ensure local rolling parquet exists when canonical copy is stored in S3
	if storage.is_s3() and not initial and not os.path.isfile(file): storage.ensure_local(file, GEO_DIR)
	# Skip GBIF API update when credentials are missing
	if not settings.GBIF_USER or not settings.GBIF_PASSWORD:
		# Soft-skip when we already have a local occurrence baseline
		if not initial:
			mesologger.info('GBIF credentials missing, skipping occurrence update and reusing local occurrences.parquet')
			return
		# Hard-stop bootstrap when there is no local baseline at all
		mesologger.info('GBIF credentials missing, skipping occurrence bootstrap')
		mesologger.info('Register credentials at https://www.gbif.org/user/profile and set them in canopy/secrets.py')
		raise RuntimeError('No local GBIF occurrences.parquet and no GBIF credentials available')
	# An existing baseline needs its manifest to establish the incremental cutoff
	manifest = get_manifest() or {}
	if not initial and not manifest:
		mesologger.info('No GBIF occurrence manifest found, skipping incremental update')
		return
	# Check the pending export once or submit a new request for a later run
	async with gbif_session() as session:
		filename = await get_occurrence_archive(session, manifest, initial)
	# Without a baseline, geo must wait for a successful bootstrap
	if not filename:
		if initial: raise RuntimeError('Initial GBIF occurrence export unavailable, retry on the next run')
		return
	# Merge a delta only when the rolling baseline already exists
	if not initial:
		process_incremental_update(manifest, filename)
		return
	# Persist the full baseline before advancing its cutoff
	distill_occurrences()
	manifest['latest_download'] = manifest.get('latest_download_request') or datetime.now(timezone.utc).isoformat()
	# Preserve the initial completion timestamp across runs
	manifest['initial_download'] = manifest.get('initial_download') or datetime.now(timezone.utc).isoformat()
	# Commit the processed key and cutoff together
	manifest['last_processed_download_key'] = manifest['current_download_key']
	save_manifest(manifest)

# Give GBIF a head start during --download without fetching the baseline or archive
async def prepare_occurrences():
	# Ordinary source downloads do not require GBIF credentials
	if not settings.GBIF_USER or not settings.GBIF_PASSWORD: return
	# Leave outstanding exports for geo, even if GBIF has already completed them
	manifest = get_manifest() or {}
	if pending_download_key(manifest): return
	# Check storage metadata only to select a bootstrap or delta
	initial = not storage.exists(os.path.join(GEO_DIR, 'occurrences.parquet'))
	try:
		async with gbif_session() as session:
			await request_update_from_gbif(session, manifest, initial)
	except (aiohttp.ClientError, TimeoutError) as error:
		# Geo can still submit the request if GBIF is unavailable during downloads
		mesologger.error(f'Could not request GBIF occurrence export: {error}')

# Keep GBIF credentials separate from the shared source download session
def gbif_session():
	auth = BasicAuth(settings.GBIF_USER, settings.GBIF_PASSWORD)
	return aiohttp.ClientSession(auth=auth, headers={'User-Agent': user_agent})

# Only a successful merge or bootstrap clears a valid pending export
def pending_download_key(manifest):
	key = manifest.get('current_download_key')
	if key != manifest.get('last_processed_download_key'): return key

# Check an outstanding job before applying the limit on new submissions
async def get_occurrence_archive(session, manifest, initial):
	key = pending_download_key(manifest)
	if key:
		try:
			# GBIF reports the final byte count and download link in the job metadata
			async with session.get(GBIF_API_HOST + 'occurrence/download/' + key) as response:
				# A missing job cannot produce a download
				if response.status == 404: job = {'status': 'NOT_FOUND'}
				else:
					# Keep the key on temporary API errors
					response.raise_for_status()
					job = await response.json()
		except (aiohttp.ClientError, TimeoutError, ValueError) as error:
			mesologger.error(f'Could not check GBIF occurrence export {key}: {error}')
			return
		# Leave active and suspended jobs pending until the next run
		status = job.get('status')
		mesologger.info(f'GBIF occurrence export {key}: {status}')
		if status == 'SUCCEEDED':
			# Do not merge an old unpinned export into an XR baseline
			if job['request'].get('checklistKey') == CHECKLIST_KEY:
				# Keep incremental archives separate by request key
				filename = 'occurrences.zip' if initial else f'occurrence_update.{key}.zip'
				if await download_pending_occurrence_file(job, filename): return filename
				return
			mesologger.warning(f'GBIF occurrence export {key} did not select XR')
		elif status not in ('CANCELLED', 'KILLED', 'FAILED', 'FILE_ERASED', 'NOT_FOUND'): return
		# Retire only unusable requests without advancing the successful cutoff
		manifest.pop('current_download_key')
		save_manifest(manifest)
	# Keep standalone geo able to request an export without a preceding --download
	await request_update_from_gbif(session, manifest, initial)

# Start a new GBIF batch job from either download or geo
async def request_update_from_gbif(session, manifest, initial=False):
	# Limit new requests, not checks of existing jobs
	requested = manifest.get('latest_download_request')
	if requested and datetime.now(timezone.utc) - datetime.fromisoformat(requested) <= timedelta(days=1):
		mesologger.info('Already requested a GBIF occurrence export within the last 24 hours')
		return
	# Log request mode
	mesologger.info(f"Requesting {'initial' if initial else 'latest'} occurrences from GBIF...")
	# Build shared predicate base for both initial and incremental runs
	predicates = [
		{
			# Exclude Animalia and its descendants using the XR checklist
			# December 2026: retain 150 million more records than plants and fungi alone without downloading 2.83 billion animal records
			"type": "not",
			"predicate": {"type": "equals", "key": "TAXON_KEY", "value": "N", "checklistKey": CHECKLIST_KEY}
		},
		{
			"type": "equals",
			"key": "HAS_COORDINATE",
			"value": True
		},
		{
			"type": "equals",
			"key": "OCCURRENCE_STATUS",
			"value": "DETECTED"
		}
	]
	# Add MODIFIED cutoff only for incremental updates
	if not initial:
		# Get timestamp for latest occurrence we know
		timestamp = manifest.get('latest_download') or manifest.get('initial_download')
		# Skip incremental request when no baseline timestamp exists
		if not timestamp:
			mesologger.info('No occurrence baseline timestamp in manifest, skipping incremental request')
			return
		# Prepend modified cutoff for incremental delta request
		predicates.insert(0, {
			"type": "greaterThan",
			"key": "MODIFIED",
			"value": timestamp[:10]
		})
	# Build request body
	request_body = {
		"creator": settings.GBIF_USER,
		"sendNotification": False,
		"format": "SIMPLE_PARQUET",
		"checklistKey": CHECKLIST_KEY,
		"predicate": {
			"type": "and",
			"predicates": predicates
		}
	}
	# Send request to GBIF async download endpoint
	async with session.post(GBIF_API_HOST + 'occurrence/download/request', json=request_body) as resp:
		# Log and stop when GBIF rejects request creation
		if resp.status != 201:
			mesologger.error(f"{ resp.status } error requesting {'initial' if initial else 'latest'} GBIF occurrences: { await resp.text() }")
			return
		# Remember pending request key
		current_download_key = await resp.text()
		manifest['current_download_key'] = current_download_key
		manifest['latest_download_request'] = datetime.now(timezone.utc).isoformat()
		save_manifest(manifest)
		# Log success
		mesologger.info(f"Successfully requested dataset creation { current_download_key } with {'initial' if initial else 'latest'} occurrences from GBIF")

# Reject incomplete downloads before reading the ZIP directory
def is_valid_zip(path: str, expected_size: int) -> bool:
	# Check both cached and newly downloaded archives against GBIF's final byte count
	if not os.path.isfile(path) or os.path.getsize(path) != expected_size: return False
	# Validate zip central directory
	try:
		with zipfile.ZipFile(path, 'r') as z: z.namelist()
		return True
	except Exception: return False

# Download a completed GBIF export without advancing the processing cutoff
async def download_pending_occurrence_file(job, filename):
	# Wait for complete metadata instead of guessing readiness from HTTP headers
	url = job.get('downloadLink')
	expected_size = job.get('size') or 0
	if not url or expected_size <= 0:
		mesologger.warning('GBIF has not supplied a download link and final size, retrying next run')
		return False
	# Reuse an archive after an interrupted processing run only if it matches the job
	filepath = os.path.join(TMP_DIR, filename)
	if is_valid_zip(filepath, expected_size): return True
	# Remove stale or corrupt partial archives before downloading again
	if os.path.isfile(filepath): os.remove(filepath)
	# Let the existing downloader handle the transfer
	if not await aria_download(filename, url, 4, TMP_DIR): return False
	# Keep the job pending if the transfer was incomplete or the ZIP is unreadable
	if not is_valid_zip(filepath, expected_size):
		mesologger.warning(f'GBIF archive {filename} failed size or ZIP validation, retrying next run')
		return False
	return True

# Decode upcoming Parquet members in parallel and yield them in archive order
def read_occurrence_files(zip, files, workers, batch_size):
	columns = [
		# Existing occurrence processing
		'gbifid', 'taxonkey', 'kingdom', 'occurrencestatus', 'decimallatitude', 'decimallongitude', 'elevation', 'depth', 'issue',
		# Geographic quality and provenance
		'datasetkey', 'coordinateuncertaintyinmeters', 'basisofrecord',
		# Temporal evidence
		'year', 'month'
	]
	# Each reader decompresses one member and decodes only the selected columns
	def read(file):
		return pl.read_parquet(io.BytesIO(zip.read(file)), columns=columns)

	# Keep one batch plus one read per worker in flight instead of queuing the entire ZIP
	pending = deque()
	with ThreadPoolExecutor(max_workers=workers) as pool:
		for file in files:
			pending.append(pool.submit(read, file))
			# Wait for the oldest member before submitting more work
			if len(pending) >= workers + batch_size: yield pending.popleft().result()
		# Include the last members even when the archive is smaller than one batch
		while pending: yield pending.popleft().result()

# Apply the same detection and coordinate filters to snapshots and incremental exports
# Produces temp occurrences table with canonical taxon plus raw GBIF taxon key for synonym auditing
def extract_from_zip(zip: zipfile.ZipFile, db: duckdb.DuckDBPyConnection):
	# Keep all inserts on the caller's DuckDB connection
	db.execute("""
		INSTALL spatial;
		LOAD spatial;
		CREATE TEMP TABLE occurrences (
			id UBIGINT,
			taxon VARCHAR,
			taxon_raw VARCHAR,
			location GEOMETRY,
			elevation SMALLINT,
			spatial_issue BOOLEAN DEFAULT FALSE,
			datasetkey VARCHAR,
			coordinateuncertaintyinmeters DOUBLE,
			basisofrecord VARCHAR,
			year INTEGER,
			month INTEGER
		);
	""")
	# Exclude empty ZIP entries from both extraction and progress counts
	files = [file for file in zip.filelist if file.file_size]
	total = len(files)
	counter = 0
	# Use the Wikidata worker ratio and leave CPU capacity for Polars and DuckDB
	workers = max(1, (resources()[0] or 1) // 3)
	# Larger batches increased peak memory without improving throughput
	batch_size = min(workers, 10)
	mesologger.info(f"Reading occurrences with {workers} readers in batches of {batch_size} files")
	# Insert one batch at a time without copying the decoded columns into contiguous arrays
	for frames in batched(read_occurrence_files(zip, files, workers, batch_size), batch_size):
		df = pl.concat(frames, rechunk=False)
		# Preserve XR usage keys as text, including keys that contain only digits
		db.execute("""
			INSERT INTO occurrences BY NAME
			SELECT
				-- Unique occurrence ID
				gbifid AS id,
				-- Keep the original XR usage even when it points to another accepted taxon
				taxonkey AS taxon_raw,
				-- Use the original key until the accepted target is known
				taxonkey AS taxon,
				-- 3 digits gives us about ~71m lon and ~111 meters lat, which is more than enough for 1-10km grids
				-- and 30 arcsecond (~594 meters lon x  ~926 meters lat) lookups
				ST_Point(ROUND(decimallongitude, 3),ROUND(decimallatitude, 3)) AS location,
				COALESCE(elevation,depth * -1) AS elevation,
				-- Keep country mismatches and GBIF-corrected coordinates eligible for geo
				COALESCE(list_has_any(issue, [
					'ZERO_COORDINATE',
					'COORDINATE_OUT_OF_RANGE',
					'COORDINATE_INVALID',
					'SUSPECTED_SWAPPED_COORDINATE',
					'SUSPECTED_NEGATED_LONGITUDE',
					'SUSPECTED_NEGATED_LATITUDE'
				]), FALSE) AS spatial_issue,
				-- Retain source and date evidence without changing geo eligibility
				datasetkey, coordinateuncertaintyinmeters, basisofrecord, year, month
			FROM df
			-- Exclude animals but retain detections with an unknown kingdom
			WHERE kingdom IS DISTINCT FROM 'Animalia'
			AND occurrencestatus = 'DETECTED'
			AND decimallatitude IS NOT NULL AND decimallongitude IS NOT NULL
			AND NOT ST_Equals(ST_Point(decimallongitude, decimallatitude), ST_Point(0, 0));
		""")
		# Count only inserted files, including the final partial batch
		counter += len(frames)
		# Release decoded columns before collecting the next batch
		del df, frames
		# Report the retained row count after each insert
		occurrence_count = db.execute("SELECT COUNT(*) FROM occurrences").fetchone()[0]
		mesologger.info(f"Extracted {occurrence_count:,} occurrences from {counter} of {total} files", extra={'sameline': True})
	# Refresh final row and unmatched-key counts in one scan for accurate logging
	occurrence_count, unmatched_taxon_count = db.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE taxon IS NULL) FROM occurrences").fetchone()
	# Print final extraction summary on the same carriage-return line as progress output
	mesologger.info(f"Successfully extracted {occurrence_count:,} occurrences from {total} files".ljust(96), extra={'sameline': True})
	# Report rows that downstream taxonomy joins cannot match
	if unmatched_taxon_count: mesologger.warning(f"Extracted {unmatched_taxon_count:,} occurrences with NULL taxonkeys")
	# Resolve synonyms to accepted GBIF keys once during ingest so geo stage can stay simple
	resolve_occurrence_taxonkeys(db)
	# Finish progress line with newline
	

# Resolve XR usages with an accepted_raw target and keep all other keys unchanged
# This keeps geo stage lightweight and avoids heavy synonym joins during habitat processing
def resolve_occurrence_taxonkeys(db: duckdb.DuckDBPyConnection):
	# Find the processed GBIF taxonomy for synonym mapping
	gbif_file = get_file('gbif', PROCESSED_DIR)
	if not gbif_file:
		# Require the taxonomy outside debug mode
		if not settings.DEBUG: raise FileNotFoundError('No processed GBIF taxonomy found')
		# Debug runs can keep the raw keys assigned during extraction
		mesologger.warning('No processed GBIF parquet found, using raw occurrence taxon keys')
		return
	# Build GBIF parquet path and URL for DuckDB reads (local path or s3 URL)
	gbif_path = os.path.join(PROCESSED_DIR, gbif_file)
	gbif_url = storage.parquet_url(gbif_path)
	# Configure DuckDB S3 settings when reading GBIF parquet from object storage
	if storage.is_s3(): storage.configure_duckdb(db)
	# Materialize compact synonym mapping table from processed GBIF backbone
	# Fall back gracefully when older processed gbif parquets do not yet include accepted_raw
	try:
		db.execute(f"""
			CREATE TEMP TABLE gbif_synonym_map AS
			SELECT id_raw AS synonym_key, accepted_raw AS accepted_key
			FROM read_parquet('{gbif_url}')
			WHERE accepted_raw IS NOT NULL;
		""")
		# Update synonym rows with scalar-subquery mapping (winner in ABTEST11)
		db.execute("""
			UPDATE occurrences
			SET taxon = COALESCE((
				SELECT m.accepted_key
				FROM gbif_synonym_map m
				WHERE m.synonym_key = occurrences.taxon_raw
			), taxon_raw)
			WHERE taxon_raw IN (SELECT synonym_key FROM gbif_synonym_map);
		""")
		# Optionally collect mapped row count in verbose mode only to avoid an extra full scan
		if settings.VERBOSE:
			mapped_count = db.execute("SELECT COUNT(*) FROM occurrences WHERE taxon != taxon_raw").fetchall()[0][0]
			mesologger.info(f"Mapped {mapped_count:,} occurrence rows to accepted GBIF synonym targets")
		# Otherwise keep log lightweight for large daily runs
		else: mesologger.info("Mapped synonym occurrence keys to accepted GBIF targets")
	except Exception as error:
		# Preserve raw key behavior when synonym mapping columns are unavailable
		mesologger.warning(f"GBIF synonym mapping unavailable, using raw occurrence taxon keys {type(error).__name__}: {error}")
		db.execute("UPDATE occurrences SET taxon = taxon_raw")

# Apply incremental GBIF download: merge new/updated occurrences into existing parquet
def process_incremental_update(manifest,filename):
	# Spawn zipfile and DuckDB
	with zipfile.ZipFile(os.path.join(TMP_DIR, filename), 'r') as zip, duckdb.connect(':memory:') as db:
		# Route DuckDB spill files to canopy temp directory before heavy joins/updates
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Use shared function to get updates
		extract_from_zip(zip,db)
		# Check if we even have any new occurrences
		new_occurrences = db.execute("SELECT COUNT(*) FROM occurrences").fetchall()[0][0]
		if not new_occurrences or new_occurrences == 0:
			mesologger.info(f"No new occurrences in incremental update")		
		# Otherwise process them	
		else:
			# Load existing geoparquet into DuckDB for merge
			# Ensure rolling occurrence parquet is available locally for DuckDB read
			existing_path = storage.ensure_local(os.path.join(GEO_DIR,'occurrences.parquet'), GEO_DIR)
			existing_occurrence_parquet = db.read_parquet(existing_path)
			db.execute(f"""
				INSTALL spatial;
				LOAD spatial;
				CREATE TABLE existing_occurrences AS SELECT * FROM existing_occurrence_parquet;
			""")
			count = db.execute("SELECT COUNT(*) FROM existing_occurrences").fetchone()[0]
			mesologger.info(f"Loaded {count:,} occurrences from existing {os.path.join(GEO_DIR,'occurrences.parquet')}")
			# Count incoming rows that match existing occurrence ids
			updated_count = db.execute("""
				SELECT COUNT(*)
				FROM occurrences AS source
				WHERE EXISTS (
					SELECT 1 FROM existing_occurrences AS target WHERE target.id = source.id
				);
			""").fetchone()[0]
			# Upsert: update changed occurrences, then insert new ones
			db.execute("""
				UPDATE existing_occurrences
				SET taxon = occurrences.taxon,
					taxon_raw = occurrences.taxon_raw,
					location = occurrences.location,
					elevation = occurrences.elevation,
					spatial_issue = occurrences.spatial_issue,
					datasetkey = occurrences.datasetkey,
					coordinateuncertaintyinmeters = occurrences.coordinateuncertaintyinmeters,
					basisofrecord = occurrences.basisofrecord,
					year = occurrences.year,
					month = occurrences.month
				FROM occurrences WHERE existing_occurrences.id = occurrences.id;
			""")
			# Log how many incoming occurrences mapped to existing ids
			mesologger.info(f"Updated {updated_count:,} existing occurrences")
			# Insert occurrences not already in existing set
			db.execute("""
				INSERT INTO existing_occurrences BY NAME
				SELECT * FROM occurrences AS source
				WHERE NOT EXISTS (SELECT 1 FROM existing_occurrences AS target WHERE target.id = source.id);
			""")
			mesologger.info(f"Added {db.execute("SELECT COUNT(*) FROM existing_occurrences").fetchall()[0][0]-count:,} new occurrences")
			# Check data
			if settings.VERBOSE: db.sql("SELECT * FROM occurrences").show(max_rows=200)
			# Keep the rolling baseline intact while Polars writes the replacement
			tmp_path = existing_path + '.polars.tmp'
			# Read GeoArrow points as the WKB bytes expected by the geo pipeline
			pl.register_extension_type('geoarrow.wkb', as_storage=True)
			# DuckDB COPY can stall on Windows when rewriting the full occurrence table
			# Stream ordered Arrow batches through Polars and retain the GeoParquet metadata for the WKB column
			db.table('existing_occurrences').pl(lazy=True).sink_parquet(tmp_path, compression='snappy', metadata={'geo': pl.read_parquet_metadata(existing_path)['geo']})
			# Replace the baseline only after the writer closes the file
			os.replace(tmp_path, existing_path)
			# Upload refreshed rolling occurrence parquet to S3 when backend is active
			if storage.is_s3(): storage.upload(os.path.join(GEO_DIR, 'occurrences.parquet'))
			mesologger.info(f"Wrote updated occurrences.parquet to {GEO_DIR}")
		# Commit the export request time only after extraction and any rolling parquet upload succeeded
		manifest['latest_download'] = manifest['latest_download_request']
		# Mark the successfully persisted incremental archive complete
		if manifest.get('current_download_key'): manifest['last_processed_download_key'] = manifest.get('current_download_key')
		# Persist the safe request cutoff and processed key together
		save_manifest(manifest)
		mesologger.info(f"Updated manifest, occurrence update complete")

# Initial bootstrap: extract full GBIF occurrence snapshot (~200GB zip) into geoparquet
def distill_occurrences():		
	mesologger.info(f"############### Processing GBIF occurrences ###############")
	# Pointer to zip and spawn db
	with zipfile.ZipFile(os.path.join(TMP_DIR, f"occurrences.zip"), 'r') as zip, duckdb.connect(':memory:') as db:
		# Route DuckDB spill files to canopy temp directory before heavy extract/mapping writes
		db.execute(f"SET temp_directory = '{TMP_DIR}'")
		# Use shared function
		extract_from_zip(zip,db)
		# Write to disc using COPY as write_parquet() doesn't do geoparquet well
		db.execute(f"""COPY occurrences TO '{os.path.join(GEO_DIR, "occurrences.parquet")}';""")
		# Upload freshly distilled rolling occurrence parquet to S3 when backend is active
		if storage.is_s3(): storage.upload(os.path.join(GEO_DIR, 'occurrences.parquet'))
		mesologger.info(f"Wrote occurrences.parquet to {GEO_DIR}")

# Load occurrence manifest (tracks download keys and processing state)
def get_manifest() -> dict:
	# Try fetching manifest
	try: 
		return storage.read_json(os.path.join(GEO_DIR,'manifest.json'))
	# Error logging
	except FileNotFoundError: mesologger.error(f"No GBIF occurrence manifest found")
	except json.JSONDecodeError: mesologger.error(f"GBIF occurrence manifest corrupted")

# Persist the same manifest for bootstrap and incremental updates
def save_manifest(manifest: dict):
	# Write manifest atomically from in-memory dict
	storage.write_json(os.path.join(GEO_DIR,'manifest.json'), manifest)
