# HousingKG-NL build pipeline (Group 7)
#
# Source registers -> processed CSVs (profiling) and a Neo4j property graph
# (the deliverable KG). Neo4j runs in a local Docker container; the build
# scripts talk to it over Bolt (config via NEO4J_* env, see scripts/neo4j_io.py).
#
# Typical first run:
#     make venv            # create .venv from uv.lock (add venv-viz for the map)
#     make neo4j-up        # start the database
#     make corop           # fetch the CBS geography spine
#     make kg              # geography + BAG + certificates + stats
#
# Override data snapshots on the command line, e.g.
#     make build-bag BAG_GPKG=data/raw/bag/2026-06-01/bag-light.gpkg

PY      := .venv/bin/python
DATA    := data
RAW     := $(DATA)/raw
PROC    := $(DATA)/processed
MANIFEST := $(DATA)/manifests

CBS_YEAR     := 2026
COROP_CSV    := $(DATA)/gemeente_corop_$(CBS_YEAR).csv
BAG_GPKG     := $(RAW)/bag/2026-05-17/bag-light.gpkg
EP_ZIP       := $(RAW)/ep-online/2026-05-01/totaalbestand.zip
BAG_SNAPSHOT := 2026-05-17
EP_SNAPSHOT  := 2026-05-01
CBS_SNAPSHOT := 2026-03-31

NEO4J_CONTAINER := knoweng-neo4j
NEO4J_IMAGE     := neo4j:5.26
NEO4J_PASSWORD  ?= knoweng123

.PHONY: help venv venv-viz corop profile profile-bag profile-ep \
        kg build-geography build-bag build-certificates aggregate choropleth \
        manifest neo4j-up neo4j-down neo4j-wipe clean

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN{FS=":.*?## "}{printf "  %-18s %s\n", $$1, $$2}'

venv: ## create .venv from pyproject/uv.lock (core pipeline deps)
	uv sync

venv-viz: ## same, plus the viz extra (geopandas/matplotlib) for the choropleth
	uv sync --extra viz

# ---------- source acquisition / profiling ----------

corop: ## fetch CBS municipality -> COROP mapping
	$(PY) -m scripts.fetch_corop --year $(CBS_YEAR) --out $(DATA) -v

profile: profile-bag profile-ep ## run all profiling passes

profile-bag: ## profile the BAG geopackage into processed CSVs
	$(PY) -m scripts.profile_bag --gpkg $(BAG_GPKG) --corop $(COROP_CSV) --out $(PROC) -v

profile-ep: ## profile the EP-Online totaalbestand into processed CSVs
	$(PY) -m scripts.profile_ep_online --zip $(EP_ZIP) \
		--pc4-lookup $(PROC)/bag_pc4_to_gemeente.csv --out $(PROC) -v

# ---------- knowledge-graph build ----------

kg: build-geography build-bag build-certificates aggregate ## full KG build (order matters)

build-geography: ## load CBS Province/COROP/Municipality spine
	$(PY) -m scripts.build_geography --corop $(COROP_CSV) \
		--snapshot-date $(CBS_SNAPSHOT) -v

build-bag: ## load BAG residential Pand/Verblijfsobject (needs geography)
	$(PY) -m scripts.build_bag --gpkg $(BAG_GPKG) \
		--snapshot-date $(BAG_SNAPSHOT) -v

build-certificates: ## load EP-Online certificates (needs BAG)
	$(PY) -m scripts.build_certificates --zip $(EP_ZIP) \
		--snapshot-date $(EP_SNAPSHOT) -v

aggregate: ## materialise MunicipalityStats / COROPStats (needs all layers)
	$(PY) -m scripts.aggregate_stats --snapshot-date $(BAG_SNAPSHOT) -v

# ---------- visual analytics ----------

choropleth: ## render the RQ2 building-age deviation map (needs venv-viz)
	$(PY) -m scripts.build_choropleth

# ---------- provenance ----------

manifest: ## pin SHA-256 of every raw snapshot input (one file per snapshot)
	@mkdir -p $(MANIFEST)
	sha256sum $(BAG_GPKG) > $(MANIFEST)/bag-$(BAG_SNAPSHOT).sha256
	sha256sum $(EP_ZIP)   > $(MANIFEST)/ep-online-$(EP_SNAPSHOT).sha256
	sha256sum $(RAW)/cbs/86247NED/$(CBS_SNAPSHOT)/typed_dataset.json $(COROP_CSV) \
		> $(MANIFEST)/cbs-$(CBS_SNAPSHOT).sha256 2>/dev/null \
		|| sha256sum $(COROP_CSV) > $(MANIFEST)/cbs-$(CBS_SNAPSHOT).sha256
	@echo "wrote manifests to $(MANIFEST)/"

# ---------- database lifecycle ----------

neo4j-up: ## start the Neo4j container (persistent volume)
	docker run -d --name $(NEO4J_CONTAINER) \
		-p 7474:7474 -p 7687:7687 \
		-v knoweng_neo4j_data:/data -v knoweng_neo4j_logs:/logs \
		-e NEO4J_AUTH=neo4j/$(NEO4J_PASSWORD) \
		-e NEO4J_server_memory_heap_max__size=2G \
		$(NEO4J_IMAGE)

neo4j-down: ## stop and remove the container (data volume survives)
	-docker rm -f $(NEO4J_CONTAINER)

neo4j-wipe: ## delete all graph data (keeps the container running)
	docker exec $(NEO4J_CONTAINER) cypher-shell -u neo4j -p $(NEO4J_PASSWORD) \
		"MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 50000 ROWS"

clean: ## remove processed CSVs (raw data and KG untouched)
	rm -f $(PROC)/*.csv
