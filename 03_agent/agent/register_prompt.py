"""Register the Remessa system prompt to the MLflow Prompt Registry (UC).

Run inside Databricks (or anywhere authenticated to the target catalog). Registers
the current ``SYSTEM_PROMPT_DEFAULT`` (prompts.py) as a NEW version of
``${catalog}.agents.remessa_system_prompt`` and moves the given alias
(default ``production``) to it. ``agent.py`` loads that alias at runtime.

To prepare an A/B comparison, register a tweaked prompt under a different alias:
  python register_prompt.py "tom mais conciso" --alias candidate
then run the eval harness with REMESSA_PROMPT_ALIAS=candidate.

Usage:
  python register_prompt.py ["mensagem de commit"] [--alias <alias>]
"""
import sys

import mlflow

from prompts import PROMPT_NAME, SYSTEM_PROMPT_DEFAULT

mlflow.set_registry_uri("databricks-uc")


def main(commit_message: str, alias: str) -> None:
    pv = mlflow.genai.register_prompt(
        name=PROMPT_NAME,
        template=SYSTEM_PROMPT_DEFAULT,
        commit_message=commit_message,
        tags={"agent": "remessa_dataops_copilot", "lang": "pt-BR"},
    )
    print(f"[register_prompt] registered {pv.name} v{pv.version}")

    mlflow.genai.set_prompt_alias(PROMPT_NAME, alias=alias, version=pv.version)
    print(f"[register_prompt] alias @{alias} -> v{pv.version}")
    print(f"[register_prompt] uri: prompts:/{PROMPT_NAME}@{alias}")


if __name__ == "__main__":
    args = sys.argv[1:]
    alias = "production"
    if "--alias" in args:
        i = args.index("--alias")
        alias = args[i + 1]
        del args[i : i + 2]
    commit = args[0] if args else "Registro inicial do system prompt da Remessa data-ops"
    main(commit, alias)
