# Developer shortcuts. Windows: run from Git Bash, or copy the commands.
PROTOC ?= protoc
GO ?= go
SERVICES := gateway orchestration email ai application

.PHONY: proto build test vet up up-local up-supabase down logs db-provision db-harden db-verify
proto: ## regenerate Go code from proto/ (needs protoc, protoc-gen-go, protoc-gen-go-grpc on PATH)
	cd proto && $(PROTOC) -I . --go_out=../backend --go_opt=module=orchhub --go-grpc_out=../backend --go-grpc_opt=module=orchhub \
	  $$(find orchhub -name '*.proto')
build:
	cd backend && for s in $(SERVICES); do $(GO) build -o bin/$$s ./cmd/$$s || exit 1; done
vet:
	cd backend && $(GO) vet ./...
test: ## DB tests need TEST_DATABASE_URL (any Postgres; each test uses its own schema)
	cd backend && $(GO) test ./...
# DATABASE_MODE is read from .env (local | supabase); local additionally starts the bundled Postgres (profile local-db).
MODE := $(shell sed -n 's/^DATABASE_MODE=\([a-z]*\).*/\1/p' .env 2>/dev/null | head -1)
up: ## start the stack in the mode configured in .env
	@if [ "$(MODE)" = "supabase" ]; then $(MAKE) up-supabase; else $(MAKE) up-local; fi
up-local:
	DATABASE_MODE=local docker compose --profile local-db up --build -d
up-supabase: ## hosted Postgres: no local database container is started
	DATABASE_MODE=supabase docker compose up --build -d
db-provision: ## create/refresh the Supabase service schemas + restricted roles and write *_DATABASE_URL to .env
	bash scripts/supabase.sh provision
db-harden: ## row level security on every service table (run after the services have migrated)
	bash scripts/supabase.sh harden
db-verify: ## isolation + per-role connectivity/TLS checks against Supabase
	bash scripts/supabase.sh verify
down:
	docker compose down
logs:
	docker compose logs -f $(SERVICES)
