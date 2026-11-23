# BOC Data Lakehouse - Makefile
.PHONY: up down status logs reset seed clean-landing dashboard help full-up full-down full-status full-reset \
       governance-up governance-down governance-status governance-logs \
       keycloak-logs ranger-logs atlas-logs \
       init-keycloak init-ranger init-atlas \
       test-governance

help:
	@echo "BOC Data Lakehouse Targets:"
	@echo ""
	@echo "  Core Services:"
	@echo "    make up              Start all core containers in detached mode"
	@echo "    make down            Stop all core containers"
	@echo "    make status          Show running containers and memory usage"
	@echo "    make logs            Tail core container logs"
	@echo "    make seed            Provision Superset Gold datasets and the executive dashboard"
	@echo "    make reset           Stop containers and wipe volume data"
	@echo "    make clean-landing   Clean landing zone files"
	@echo ""
	@echo "  Governance & Security (Keycloak, Ranger, Atlas):"
	@echo "    make governance-up   Start governance stack (requires core up)"
	@echo "    make governance-down Stop governance stack"
	@echo "    make governance-status Show governance container status"
	@echo "    make governance-logs Tail governance logs"
	@echo "    make keycloak-logs   Tail Keycloak logs"
	@echo "    make ranger-logs     Tail Ranger logs"
	@echo "    make atlas-logs      Tail Atlas logs"
	@echo "    make init-keycloak   Initialize Keycloak realm (run after governance-up)"
	@echo "    make init-ranger     Initialize Ranger policies (run after governance-up)"
	@echo "    make init-atlas      Initialize Atlas types (run after governance-up)"
	@echo "    make test-governance Test governance integration"

# ========================================================================
# CORE SERVICES
# ========================================================================
up:
	docker compose up -d
	@echo "Services started."
	@echo "  Simulator:  http://localhost:8090"
	@echo "  Superset:   http://localhost:8088 (Keycloak sign-in requires governance-up)"
	@echo "  Trino:      https://localhost:8085 (Keycloak OAuth; self-signed dev certificate)"
	@echo "  Spark UI:   http://localhost:8080 (Master), http://localhost:8081 (Worker)"

down:
	docker compose down

status:
	docker compose ps
	docker stats --no-stream

logs:
	docker compose logs -f --tail=50

seed:
	@echo "Provisioning Superset datasets and dashboard metadata..."
	docker compose exec -T superset python /app/superset/init/rebuild_dashboard.py

reset:
	docker compose down -v
	rm -rf volumes/landing/* volumes/minio/* volumes/postgres/* || true
	docker compose up -d

clean-landing:
	find volumes/landing -type f -delete 2>/dev/null || true

dashboard:
	@echo "Starting Central Lakehouse Architecture & Health Dashboard at http://localhost:8095"
	python dashboard/server.py

# ========================================================================
# GOVERNANCE & SECURITY STACK
# ========================================================================
# Uses both docker-compose.yml and docker-compose-governance.yml
GOV_COMPOSE = docker compose -f docker-compose.yml -f docker-compose-governance.yml

governance-up:
	@echo "Starting governance dependencies (Keycloak, Solr, Zookeeper, Kafka, Kafka UI)..."
	$(GOV_COMPOSE) up -d keycloak solr zookeeper kafka kafka-ui
	@echo "Starting Ranger after its health dependencies are ready..."
	$(GOV_COMPOSE) up -d ranger-admin ranger-usersync
	@echo "Starting Atlas after its health dependencies are ready..."
	$(GOV_COMPOSE) up -d atlas
	@echo ""
	@echo "Governance Stack Started!"
	@echo "  Keycloak:   http://localhost:8082 (credentials in .env)"
	@echo "  Ranger:     http://localhost:6080 (credentials in .env)"
	@echo "  Atlas:      http://localhost:21000 (credentials in .env)"
	@echo "  Solr:       http://localhost:8983"
	@echo "  Kafka:      localhost:9092"
	@echo "  Kafka UI:   http://localhost:8089"
	@echo "  Zookeeper:  localhost:2181"

governance-down:
	$(GOV_COMPOSE) stop keycloak solr zookeeper kafka kafka-ui ranger-admin ranger-usersync atlas atlas-trino-hook atlas-spark-hook

governance-status:
	$(GOV_COMPOSE) ps
	docker stats --no-stream --filter "name=boc-keycloak" --filter "name=boc-ranger" --filter "name=boc-atlas" --filter "name=boc-solr" --filter "name=boc-kafka" --filter "name=boc-zookeeper"

governance-logs:
	$(GOV_COMPOSE) logs -f --tail=50

keycloak-logs:
	$(GOV_COMPOSE) logs -f --tail=100 keycloak

ranger-logs:
	$(GOV_COMPOSE) logs -f --tail=100 ranger-admin ranger-usersync

atlas-logs:
	$(GOV_COMPOSE) logs -f --tail=100 atlas

# ========================================================================
# INITIALIZATION
# ========================================================================
init-keycloak:
	@echo "Keycloak realm is imported on first initialization via realm-export.json"
	@echo "Verify at: http://localhost:8082/admin/master/console/#/boc"
	@echo "Use credentials configured in .env and the imported realm."
	@echo "Existing persistent realms are not overwritten on every start."

init-ranger:
	@echo "Guidance only: this target does not create Ranger policies."
	@echo "Initializing Ranger policies for BOC data domains..."
	@echo "1. Login to Ranger at http://localhost:6080"
	@echo "2. Create service: boc_hadoop (type: Hadoop)"
	@echo "3. Configure policies per governance/access_matrix.yaml"
	@echo "   - bronze: data_engineer (SELECT, INSERT, UPDATE)"
	@echo "   - silver: data_engineer, analyst (SELECT)"
	@echo "   - gold: analyst, risk_officer (SELECT)"
	@echo "   - PII masking: nic, mobile, name, card_token, bin, last4, auth_code"
	@echo "4. Enable tag-based policies from Atlas classifications"
	@echo ""
	@echo "Apply and verify policies in the Ranger UI; policy synchronization is not automated by this target."

init-atlas:
	@echo "Guidance only: this target does not import type definitions."
	@echo "Initializing Atlas types for BOC source systems..."
	@echo "1. Login to Atlas at http://localhost:21000"
	@echo "2. Import the definitions from governance/atlas_types.json through the Atlas API"
	@echo "3. Classifications: PII, PCI, CONFIDENTIAL, PUBLIC, INTERNAL"
	@echo "4. Optional hooks can capture lineage when configured and started."
	@echo ""
	@echo "Use the Atlas credentials from .env for API calls; do not put passwords in shell history."
	@echo "Type definitions are available in governance/atlas_types.json."

test-governance:
	@echo "Testing Governance Integration..."
	@echo ""
	@echo "1. Keycloak Health:"
	@curl -s http://localhost:8082/health/ready | jq . || echo "Keycloak not ready"
	@echo ""
	@echo "2. Ranger Health:"
	@curl -s http://localhost:6080/health | jq . || echo "Ranger not ready"
	@echo ""
	@echo "3. Atlas Health:"
	@curl -s http://localhost:21000/api/atlas/admin/version | jq . || echo "Atlas not ready"
	@echo ""
	@echo "4. Solr Health:"
	@curl -s http://localhost:8983/solr/admin/cores?action=STATUS | jq . || echo "Solr not ready"
	@echo ""
	@echo "5. Keycloak OIDC discovery:"
	@curl -s http://localhost:8082/realms/boc/.well-known/openid-configuration | jq -e '.authorization_endpoint and .token_endpoint' || echo "OIDC discovery failed"
	@echo ""
	@echo "6. Kafka UI cluster status:"
	@curl -s http://localhost:8089/api/clusters | jq -e '.status == "online"' || echo "Kafka UI or broker is unavailable"
	@echo ""
	@echo "7. Trino HTTPS endpoint:"
	@curl -k -s https://localhost:8085/v1/info | jq -e '.starting == false' || echo "Trino is unavailable"

# ========================================================================
# FULL STACK
# ========================================================================
full-up: up governance-up
	@echo ""
	@echo "============================================"
	@echo "  BOC Data Lakehouse - FULL STACK RUNNING"
	@echo "============================================"
	@echo ""
	@echo "Core Services:"
	@echo "  Simulator:  http://localhost:8090"
	@echo "  Superset:   http://localhost:8088"
	@echo "  Trino:      https://localhost:8085 (Keycloak OAuth; self-signed dev certificate)"
	@echo "  Spark UI:   http://localhost:8080 / 8081"
	@echo ""
	@echo "Governance & Security:"
	@echo "  Keycloak:   http://localhost:8082"
	@echo "  Ranger:     http://localhost:6080"
	@echo "  Atlas:      http://localhost:21000"
	@echo "  Solr:       http://localhost:8983"
	@echo "  Kafka UI:   http://localhost:8089"
	@echo ""

full-down: governance-down down

full-status: status governance-status

full-reset: full-down
	rm -rf volumes/landing/* volumes/minio/* volumes/postgres/* \
	       governance/keycloak_data governance/ranger_data governance/atlas_data \
	       governance/solr_data governance/kafka_data governance/zookeeper_data 2>/dev/null || true
	docker compose up -d
	$(GOV_COMPOSE) up -d