# MyCampardou (GFA Campardou)

Portail et automatisations du **GFA Campardou** (référentiel `BES-SI-GFA-2026-02`), déployés sur le socle souverain de l'Usine Logicielle (`ARCH-SYS-2026-01`) selon l'**Option B Hybride** :

- **Datamart opérationnel :** Google Sheets `MyCampardou_Compta_Tresorerie_CCA` (6 onglets)
- **Base de vérité multi-tenant RLS :** Supabase PostgreSQL (`tenant_id` + `is_tenant_member`)
- **Runner Python ARM64 :** `worker/tasks/mycampardou_compta_ingest.py` sur VM Debian Freebox Delta
- **Portail web (à venir) :** `my.campardou.fr` (Prod) / `test-my.campardou.fr` (Staging)

## Structure

- `supabase/migrations/` : Schéma SQL multi-tenant RLS du Lot 1 (`finance_accounts`, `finance_documents`, `bank_transactions`, `cca_ledger`)
- `worker/tasks/` : Scripts exécutés par le Runner Python ARM64 (`mycampardou_compta_ingest.py`)
- `.env.example` : Variables d'environnement requises pour le Runner
