# Mixpanel to HubSpot activity sync

Puts product usage on the CRM record, every day, with no server.

**Tools:** Murf.ai. Python, Mixpanel, HubSpot, GitHub Actions

## The problem

Sales could not see what a lead was doing in the product. The raw event volume was too large to load and filter in memory.

## What I built

- **Two-tier fetching.** High-value actions are exported individually. High-volume actions are counted on Mixpanel's side before download.
- **Rolling usage counts.** 24-hour, 7-day and 14-day activity on each contact.
- **No duplicates.** A self-pruning ledger records what has already been sent.
- **CRM kept clean.** Only existing contacts are updated; product users are never turned into new contacts.
- **Resilient runs.** Batched calls, rate-limit retries and a scheduled daily job in GitHub Actions.

## How it runs

![Flow](images/sync-flow.png)

## What it looks like

![Sample screen](images/sync-screen.png)

## What it gives the team

- Reps see product intent next to the deal.
- Lead lists can be filtered by recent usage.
- No server or database to maintain.

## Run it

1. Use a private repository. The sync stores contact email addresses in `data/`.
2. Add repository secrets: `MIXPANEL_PROJECT_ID`, `MIXPANEL_SA_USERNAME`, `MIXPANEL_SA_SECRET`, `HUBSPOT_PRIVATE_APP_TOKEN`, `HUBSPOT_CUSTOM_EVENT_NAME`.
3. Create the HubSpot contact properties listed in `sync.py` and the custom behavioral event.
4. Copy `sync.py` and `requirements.txt` to the repository root and `sync.example.yml` to `.github/workflows/sync.yml`.

Screens use made-up sample data.
