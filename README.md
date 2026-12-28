# Zeliot Demos

Demos that run on Zeliot Condense.

- [parametric-demo](parametric-demo/): real-time parametric insurance triggers from live METAR weather stations and NWS alerts.
- [risk-radar-demo](risk-radar-demo/): Portfolio Risk Radar, live hazards scored against a sample insurance portfolio on Condense. Live: https://app.condense.io/3eb48129-ce3e-4a69-add4-731c58f5ff42/
- [transport-radar](transport-radar/): Corridor Disruption Radar, a live North America map of freight corridors scored from weather, air, rail and highway feeds.
- [irop-recovery-demo](irop-recovery-demo/): comparative aircraft recovery demo. Solves the same disruption two ways (a Myopic single-day plan and an Extended Horizon rolling plan) and checks both against an independent feasibility checker, so you can see the Myopic plan look complete today and fail tomorrow.
- [pgair-transform](pgair-transform/): Postgres to MongoDB migration. A Go transform turns Debezium change events from the postgres_air sample database into nested MongoDB documents.
