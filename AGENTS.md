# Bug Board

Next.js App Router / TypeScript application for Vercel. Read README.md before changing integration behavior.

## Map

- `app/`: server-rendered dashboard pages; route handlers for OAuth, API-key metrics, Cron, CSV, and deployment controls.
- `proxy.ts` / `lib/auth.ts`: fail-closed GitHub membership gate, PKCE/session cookies, API-key validation.
- `lib/`: typed Linear/GitHub/Airflow/BigQuery/store clients, metrics, review queue, attribution, PTO, snapshots, notifications.
- `lib/refresh.ts`: ordinary Cron refreshes for fleet, metrics, and apps.
- `workflows/refresh.ts`: durable regression attribution and notifications.
- `config.yml` / `regression_overrides.yml`: existing configuration and manual attribution corrections.
- `tests/*.test.ts`: Node's test runner via tsx. `tests/*.e2e.ts`: e2e browser tests, Luna via Vercel AI Gateway.

## Validation

Use Node 24.8+; `npm ci`, `npm run check`, `npm test`, `npm run build`.
Then `npx playwright-core install chromium` and `npx e2e run tests/dashboard.e2e.ts --no-cache`.
Full `npx e2e run --no-cache` requires `AI_GATEWAY_API_KEY`; don't silently replace the provider or skip failed AI steps.
Local no-secrets pages must render unavailable states, not fabricate successful or zero activity.
Proof artifacts, .e2e/, .next/, local Workflow state, ad hoc service doubles, and credentials must not enter Git. The committed fake-data double is `tests/fixtures/`; keep it public-safe and extend it rather than adding another.

## Conventions

- The repo is TypeScript, including `eslint.config.ts`. CI check **Typescript Only Please** fails on a newly added `.js` / `.jsx` / `.cjs` / `.mjs` file unless it has a comment saying why it must be JavaScript: `allow-javascript: <reason>`.
- Prefer native Server Components, Suspense, URL filters, and forms over client state/data fetching.
- Keep fleet/store work in Cron functions and blame work in Workflow steps. Those views only read fresh snapshots.
- Extend existing YAML/types/helpers. Don't create additional team/config/route sources of truth.
- Only explicitly named team API and Cron routes escape OAuth; their handlers must authenticate.
- Keep health and `/team/stats` (aggregates only, no names, identifiers, or links) public; all hosted deployments and partially configured OAuth fail closed.
- Store publication is not a successful upload, observed runtime, tag, or dispatch. Preserve native-build matching and unverified/partial evidence states.
- No external deployment, Slack posting, DNS/OAuth change, or production shutdown without explicit operator authorization.
- Merging to `main` deploys to Production through Vercel's Git integration; see README's Deploys and rollback section.
