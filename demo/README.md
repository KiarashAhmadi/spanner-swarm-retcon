# Support swarm demo

A customer falsely claims VIP status in an email. One AI support agent upgrades the account, and others [approve refunds based on that mistake](../docs/demo-details.md#what-happens). In the operator dashboard, you can trace the mistake and undo the affected changes in Cloud Spanner while other agents keep helping customers.

## Deploy to Google Cloud

Use a billing-enabled project. Follow the [setup guide](infra/README.md#prerequisites--shared-dependencies) to install the tools, sign in with `gcloud`, set up Application Default Credentials, and configure OAuth for Identity-Aware Proxy (IAP).

Replace the placeholders, verify the project and Terraform backend, then run these commands from the repository root:

```bash
export RETCON_SPANNER_PROJECT="<project-id>"
export CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"
export RETCON_SPANNER_INSTANCE="<instance-id>"
export RETCON_REGION="europe-west1"

./infra/spanner-create.sh  # Skip if you already have a Spanner Enterprise instance.
./demo/infra/portal-deploy.sh
```

The deploy script builds the images, deploys Retcon and the portal to Cloud Run, and seeds the demo database. Open `portal_web_url` to create a support case and `dashboard_url` to inspect and undo changes.

Cloud resources and Gemini calls incur charges. [Tearing down the demo](infra/README.md#pause-resume--teardown) leaves the Spanner instance running and billable.
