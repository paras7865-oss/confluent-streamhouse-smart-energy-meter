"""``deploy`` — build everything in Confluent Cloud from your `confluent login` session.

  uv run deploy                      # new environment in us-east-1
  uv run deploy --region us-west-2   # another AWS region
  uv run deploy --yes                # skip the confirmation

No API keys to create or paste. Deploy:
  1. signs you in to the Confluent CLI if you aren't already,
  2. creates one Cloud API key from that session,
  3. runs Terraform (terraform/core): environment, cluster, Flink pool, service accounts, API keys,
  4. writes .env from Terraform's outputs,
  5. creates the tables and seeds the house profiles (the same as `uv run setup-tables`).

Running it again is safe: Terraform changes nothing that already exists. Takes about 10 minutes
the first time. `uv run destroy` removes it all.
"""

from __future__ import annotations

import argparse
import sys

from energy_guardian import infra
from energy_guardian.setup_tables import create_tables

DEFAULT_REGION = "us-east-1"


def main() -> None:
    parser = argparse.ArgumentParser(description="Deploy Energy Guardian to Confluent Cloud")
    parser.add_argument("--region", default=DEFAULT_REGION, help=f"AWS region (default {DEFAULT_REGION})")
    parser.add_argument("--yes", action="store_true", help="Do not ask for confirmation")
    args = parser.parse_args()

    print("=== Energy Guardian: deploy ===")
    infra.tool("terraform")  # fail before signing in, not after
    infra.sign_in()

    exists = infra.has_resources()
    where = "your existing deployment" if exists else f"a new Confluent Cloud environment in {args.region}"
    if not args.yes and not infra.confirm(f"Ready to deploy Energy Guardian into {where}?"):
        sys.exit("Cancelled. Nothing was created.")

    key, secret = infra.cloud_api_key()
    infra.write_private(infra.TFVARS, infra.render_tfvars(key, secret, args.region))

    print("\nRunning Terraform (about 10 minutes the first time)...")
    if not (infra.terraform("init", "-input=false") and infra.terraform("apply", "-auto-approve", "-input=false")):
        sys.exit("Terraform failed (see above). Fix the cause and run `uv run deploy` again: it picks up where it stopped.")

    outputs = infra.terraform_outputs()
    infra.write_env(outputs)
    print("\nWrote .env with the new API keys.")

    print("\nCreating the tables and seeding the house profiles...")
    if not create_tables():
        sys.exit("The environment is ready, but the tables are not. Run `uv run setup-tables` to try again.")

    print(f"""
Energy Guardian is deployed.
  In the Flink SQL workspace, use catalog {outputs["environment_name"]} and database {outputs["cluster_name"]}.
  Start the meters:   uv run meter-sim
  Remove everything:  uv run destroy""")


if __name__ == "__main__":
    main()
