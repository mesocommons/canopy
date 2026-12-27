# Fungorum Dataset Contract

## 1) Role in the importer
**Index Fungorum** (`fungorum`) is the core fungal name registry. It replaces Species Fungorum Plus.

Primary value:
- fungal identity seeding (`fungorum_id`)
- fungal acceptance and synonym votes
- hierarchy context and publication snippets

---

## 2) Data flow (what matters)

### Extracts from source
Use the full [Index Fungorum ColDP archive](https://hosted-datasets.gbif.org/index_fungorum/index_fungorum_coldp.zip), not the smaller v2 archive.
- `NameUsage.txt` supplies numeric `id_raw` and `fungorum_id`, names, authors, ranks and status.
- `parentID` supplies `parent_raw` for accepted and provisionally accepted usages, and `accepted_raw` for synonyms. Bare names have unknown acceptance.
- `indexfungorum.txt` supplies lineage and publication abbreviations. Raw-only records do not seed the backbone.
- `nameReferenceID` links to `Reference.txt`. `namePublishedInPageLink` supplies BHL page IDs.

### Consumed by fuse
Fuse currently uses Fungorum for:
- backbone insertion using the resolved kingdom
- parent voting through `parent_raw`
- fungal acceptance and synonym voting through `status_clean`
- ID linking with MycoBank and CoL
- consensus contributions for nomenclatural fields

### Extracted but currently dropped downstream
- Fuse does not use Fungorum's `publication_short` or `bhl_page`. It reads BHL page IDs from Wikidata.

---

## 3) Trust model
- **Identity linking: HIGH (fungi)**  
  Primary fungal authority and key join target for MycoBank/CoL.

- **Acceptance:** A fungal name needs an explicit `accepted` usage, a matching `CURRENT NAME RECORD NUMBER` and no `Nom. rej.` designation. Synonyms vote separately. Other fungal usages retain `status_raw` but supply no vote. Plant records do not vote through Fungorum.

- **Publication/Bibliography: MEDIUM (current usage low)**  
  Useful snippets exist, but current fuse usage is limited.

- **Distribution/Vernacular: LOW**  
  Not a primary source for these domains.

---

## 4) Edge cases and operational learnings
- Rank/status normalization is handled through shared mapping and must keep fungus-specific variants intact.
- The processor retains only Fungi and Plantae. It places Microsporidia in Fungi and identifiable fossil ferns and green algae in Plantae. It resolves missing kingdoms from ancestry or synonym targets before filtering. Fuse does not supply a default.

---

## 5) Contract matrix (feature-level)
| Feature group | Extracted in process | Used in fuse | Surfaces in distill/export | Notes |
|---|---|---|---|---|
| Backbone row + `fungorum_id` | Yes | Yes | Yes | Core fungal anchor |
| Acceptance/status | Yes | Yes | `accepted_by` | Fungal votes only |
| Name/rank/author/year votes | Yes | Yes | Yes | Consensus contributor |
| Publication (`publication_short`) | Yes | No | No | Candidate for publication merge |

---

## 6) Open decisions
1. Include Fungorum publication snippets in fused publication consensus.
2. Add explicit validation/reporting for rank-name mismatches.
