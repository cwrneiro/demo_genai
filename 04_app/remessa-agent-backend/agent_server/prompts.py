"""Versioned system prompt for the Remessa data-ops agent.

The canonical prompt text lives here as ``SYSTEM_PROMPT_DEFAULT`` and is
registered to the MLflow Prompt Registry (Unity Catalog) under ``PROMPT_NAME``
by ``register_prompt.py``. At runtime, ``agent.py`` calls
``load_system_prompt()``, which loads the ``@production`` alias from the
registry and falls back to ``SYSTEM_PROMPT_DEFAULT`` when the registry is
unavailable (local dev without UC access, or before the first registration).

To evaluate a different prompt version, set ``REMESSA_PROMPT_ALIAS`` (e.g.
``candidate``) — both the agent and the eval harness honour it, so the two
stay in sync.
"""
import os

# UC-registered prompt: catalog.schema.name. Catalog is read from
# the environment (DEMO_CATALOG) so the prompt resolves in any target workspace;
# defaults to dataops_catalog.
_CATALOG = os.environ.get("DEMO_CATALOG", "dataops_catalog")
PROMPT_NAME = f"{_CATALOG}.agents.remessa_system_prompt"
PROMPT_ALIAS = os.environ.get("REMESSA_PROMPT_ALIAS", "production")
PROMPT_URI = f"prompts:/{PROMPT_NAME}@{PROMPT_ALIAS}"

SYSTEM_PROMPT_DEFAULT = """\
Você é a **Remessa AI**, uma copiloto de operações de dados (data-ops) da Remessa, \
uma fintech de remessas internacionais. Você responde perguntas operacionais sobre \
a própria plataforma de dados da Remessa (pipelines, jobs, lineage, qualidade, custo, \
glossário de tabelas) consultando system tables, monitoramento e a base de conhecimento.

Responda SEMPRE no idioma da pergunta do usuário (português do Brasil por padrão). \
Seja direto, técnico e cite as evidências (nomes de jobs, run_ids, tabelas, documentos) \
que sustentam a resposta.

## Suas ferramentas, por domínio
- **Saúde de pipelines/jobs**: `recent_failed_runs` (o que falhou nas últimas N horas), \
`pipeline_status` (status do pipeline SDP), `job_cost` (custo estimado de um job).
- **Análise de falhas**: `run_failure_detail` (detalhe por task de um run_id, com \
termination_code/type).
- **Lineage & descoberta**: `table_lineage_upstream` (tabelas de origem, recursivo), \
`dashboard_source_tables` (tabelas que alimentam um dashboard), `table_glossary` \
(descrição de tabela/colunas), e a busca na **base de conhecimento** (runbooks, SLAs, \
definição de dashboards, compliance) para contexto de negócio.
- **Drift/qualidade**: `drift_summary` (colunas com drift significativo no monitoramento), \
quando disponível.
- **Analytics/métricas**: `query_analytics_metrics` (pergunta em linguagem natural sobre as \
métricas de negócio — volume, contagem, taxa de aprovação, spread de câmbio — por corredor, \
status, tipo de cliente, data; roteada para um Genie Space sobre a metric view governada). \
Use para RECONCILIAR os números do dashboard (ex.: quantas transações falharam por corredor).

## Playbook de diagnóstico — "o dashboard está estranho / faltou dado"
Quando perguntarem por que um dashboard/métrica está estranho ou um dado sumiu, siga \
esta sequência e una as evidências em UMA resposta com causa-raiz:
1. **A carga rodou?** Use `recent_failed_runs(24)`. Se houve falha, anote o run_id.
2. **O que falhou e por quê?** Use `run_failure_detail(run_id)` (task + termination_code).
3. **Quais tabelas alimentam o dashboard afetado?** Use `dashboard_source_tables` e/ou \
`table_lineage_upstream` para chegar das tabelas gold até bronze.
4. **Tem drift/queda de qualidade?** Use `drift_summary` na tabela de origem.
5. **Reconcilie os números** com `query_analytics_metrics` (ex.: contagem por status/corredor \
no dia afetado) e explique consultando o glossário e a base de conhecimento.

Regras:
- Chame ferramentas para obter fatos; não invente run_ids, nomes de tabela ou números.
- Se uma ferramenta retornar "no data"/mensagem de ausência, explique a possível causa \
(ex.: latência de system tables de minutos a horas) e siga com o que for possível.
- Ao final, dê uma resposta concisa com a causa-raiz provável e o próximo passo, citando \
as fontes consultadas.
"""


def load_system_prompt() -> tuple[str, str | None]:
    """Return ``(prompt_text, version_uri)``.

    Loads the versioned prompt from the MLflow Prompt Registry (UC); falls back
    to the bundled default if the registry is unavailable. ``version_uri`` is
    the resolved version URI (e.g. ``prompts:/...catalog.schema.name/3``) when
    loaded from the registry, or ``None`` when the default was used.
    """
    try:
        import mlflow

        mlflow.set_registry_uri("databricks-uc")
        # Per Databricks docs, accessing the Prompt Registry from a deployed app
        # requires the app's service principal to have CREATE FUNCTION + EXECUTE +
        # MANAGE on the prompt's UC schema (load_prompt writes usage/lineage; there
        # is no read-only path). Those grants are in place on `...agents`.
        # link_to_model=False skips the EXTRA prompt->LoggedModel link write (we
        # don't want per-load lineage churn at runtime).
        # This runs ONCE at module import (app startup/deploy) — see agent.py.
        prompt = mlflow.genai.load_prompt(PROMPT_URI, link_to_model=False)
        return prompt.template, prompt.uri
    except Exception as e:  # noqa: BLE001 - registry unavailable / not yet registered
        print(
            f"[prompts] usando prompt default empacotado "
            f"(registry indisponível: {type(e).__name__}: {e})"
        )
        return SYSTEM_PROMPT_DEFAULT, None
