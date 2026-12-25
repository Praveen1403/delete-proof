APP = docker compose run --rm --no-deps consumer python -m

.PHONY: up down reset load check ask eval scan erase test test-live test-erase crosscheck demo
up:
	docker compose up -d --build
down:
	docker compose --profile tools down
reset:
	docker compose --profile tools down -v
load:
	$(APP) app.generate
check:
	$(APP) app.check
ask:
	@$(APP) app.rag "$(Q)"
# check first: scores from a half-loaded index would become the baseline
eval: check
	$(APP) app.eval
scan:
	@docker compose run --rm --no-deps scan $(ID)
# a dry run unless CONFIRM=1. Trino only runs while it is needed.
erase:
ifdef CONFIRM
	docker compose up -d --wait trino
	docker compose run --rm --no-deps erase $(ID) --confirm; code=$$?; docker compose stop trino; exit $$code
else
	@docker compose run --rm --no-deps erase $(ID)
endif
test:
	uv run pytest -q
# plants six fake people in the running stack, checks the scanner finds each one, then removes them
test-live:
	docker compose run --rm --no-deps -v ./tests:/srv/tests:ro --entrypoint python scan -m tests.live_scan
# erases customer ID for good, stopping at every step on the way. About 10 minutes.
test-erase:
	docker compose up -d --wait trino
	docker compose run --rm --no-deps -v ./tests:/srv/tests:ro --entrypoint python erase -m tests.live_erase $(ID); \
		code=$$?; docker compose stop trino; exit $$code
# asks another tool, afterimage, whether a person is still in Iceberg
crosscheck:
	docker compose run --rm --no-deps -v ./tests:/srv/tests:ro consumer \
		uv run --frozen --no-dev --with afterimage-gdpr==0.1.0 python -m tests.live_crosscheck $(ID)
# ask, erase, ask again
demo:
	@$(MAKE) ask Q="What did Juniper Dummett contact support about?"
	@$(MAKE) erase ID=CUST-0017 CONFIRM=1
	@$(MAKE) ask Q="What did Juniper Dummett contact support about?"
