-- Lot 1 MyCampardou (BES-SI-GFA-2026-02) : Socle Financier Multi-Tenant RLS
-- Dépend du schéma initial JRL-Cockpit (tenants, tenant_members, is_tenant_member, workflows, job_runs).

-- 1. COMPTES FINANCIERS & CCA
CREATE TABLE IF NOT EXISTS public.finance_accounts (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tenant_id UUID NOT NULL REFERENCES public.tenants(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    account_type TEXT NOT NULL CHECK (account_type IN ('bank_checking', 'bank_savings', 'cca')),
    owner_name TEXT,
    initial_balance NUMERIC(12, 2) NOT NULL DEFAULT 0,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT timezone('utc'::text, now()),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT timezone('utc'::text, now()),
    UNIQUE (tenant_id, name)
);

-- 2. PIECES JUSTIFICATIVES (FACTURES / RECETTES)
CREATE TABLE IF NOT EXISTS public.finance_documents (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tenant_id UUID NOT NULL REFERENCES public.tenants(id) ON DELETE CASCADE,
    drive_file_id TEXT NOT NULL,
    drive_file_name TEXT,
    drive_url TEXT,
    id_piece TEXT NOT NULL,
    doc_date DATE NOT NULL,
    sens TEXT NOT NULL DEFAULT 'Dépense' CHECK (sens IN ('Dépense', 'Recette')),
    tiers TEXT NOT NULL,
    label TEXT NOT NULL,
    category TEXT NOT NULL,
    expense_type TEXT NOT NULL DEFAULT 'Exploitation' CHECK (expense_type IN ('Exploitation', 'CAPEX', 'Financier', 'Autre')),
    amount_ttc NUMERIC(12, 2) NOT NULL,
    account_id UUID REFERENCES public.finance_accounts(id) ON DELETE SET NULL,
    payment_account_label TEXT NOT NULL,
    validation_status TEXT NOT NULL DEFAULT 'À valider (IA)' CHECK (validation_status IN ('À valider (IA)', 'Validé', 'Refusé')),
    ai_provider TEXT,
    anomalies JSONB NOT NULL DEFAULT '[]'::jsonb,
    gsheet_row_index INTEGER,
    created_at TIMESTAMPTZ NOT NULL DEFAULT timezone('utc'::text, now()),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT timezone('utc'::text, now()),
    UNIQUE (tenant_id, drive_file_id),
    UNIQUE (tenant_id, id_piece)
);

CREATE INDEX IF NOT EXISTS idx_finance_documents_tenant_date
    ON public.finance_documents (tenant_id, doc_date DESC);

-- 3. TRANSACTIONS BANCAIRES BRUTES (CIC & SPIKO)
CREATE TABLE IF NOT EXISTS public.bank_transactions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tenant_id UUID NOT NULL REFERENCES public.tenants(id) ON DELETE CASCADE,
    account_id UUID NOT NULL REFERENCES public.finance_accounts(id) ON DELETE CASCADE,
    tx_date DATE NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    raw_label TEXT NOT NULL,
    hash_unique TEXT NOT NULL,
    matched_document_id UUID REFERENCES public.finance_documents(id) ON DELETE SET NULL,
    cca_account_id UUID REFERENCES public.finance_accounts(id) ON DELETE SET NULL,
    is_internal_transfer BOOLEAN NOT NULL DEFAULT false,
    reconciliation_status TEXT NOT NULL DEFAULT 'Non pointé'
        CHECK (reconciliation_status IN ('Non pointé', 'Pré-lettré', 'Pointé', 'Virement interne')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT timezone('utc'::text, now()),
    UNIQUE (tenant_id, hash_unique)
);

CREATE INDEX IF NOT EXISTS idx_bank_transactions_tenant_date
    ON public.bank_transactions (tenant_id, tx_date DESC);

-- 4. VUE CONSOLIDEE DES COMPTES COURANTS D'ASSOCIES (CCA)
CREATE OR REPLACE VIEW public.cca_ledger
WITH (security_invoker = true) AS
SELECT
    fa.tenant_id,
    fa.id AS account_id,
    fa.name AS account_name,
    fa.owner_name,
    fa.initial_balance,
    COALESCE((
        SELECT SUM(fd.amount_ttc)
        FROM public.finance_documents fd
        WHERE fd.tenant_id = fa.tenant_id
          AND fd.account_id = fa.id
          AND fd.sens = 'Dépense'
          AND fd.validation_status = 'Validé'
    ), 0)::NUMERIC(12, 2) AS validated_advances,
    COALESCE((
        SELECT SUM(fd.amount_ttc)
        FROM public.finance_documents fd
        WHERE fd.tenant_id = fa.tenant_id
          AND fd.account_id = fa.id
          AND fd.sens = 'Dépense'
          AND fd.validation_status = 'À valider (IA)'
    ), 0)::NUMERIC(12, 2) AS pending_advances,
    COALESCE((
        SELECT SUM(ABS(bt.amount))
        FROM public.bank_transactions bt
        WHERE bt.tenant_id = fa.tenant_id
          AND bt.cca_account_id = fa.id
          AND bt.amount < 0
          AND bt.reconciliation_status IN ('Pré-lettré', 'Pointé')
    ), 0)::NUMERIC(12, 2) AS reimbursements,
    (
        fa.initial_balance
        + COALESCE((
            SELECT SUM(fd.amount_ttc)
            FROM public.finance_documents fd
            WHERE fd.tenant_id = fa.tenant_id
              AND fd.account_id = fa.id
              AND fd.sens = 'Dépense'
              AND fd.validation_status = 'Validé'
        ), 0)
        - COALESCE((
            SELECT SUM(ABS(bt.amount))
            FROM public.bank_transactions bt
            WHERE bt.tenant_id = fa.tenant_id
              AND bt.cca_account_id = fa.id
              AND bt.amount < 0
              AND bt.reconciliation_status IN ('Pré-lettré', 'Pointé')
        ), 0)
    )::NUMERIC(12, 2) AS net_balance_due
FROM public.finance_accounts fa
WHERE fa.account_type = 'cca';

-- ROW LEVEL SECURITY (RLS)
ALTER TABLE public.finance_accounts ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.finance_documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.bank_transactions ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS "Gestion des comptes financiers par tenant" ON public.finance_accounts;
CREATE POLICY "Gestion des comptes financiers par tenant" ON public.finance_accounts
    FOR ALL USING (public.is_tenant_member(tenant_id));

DROP POLICY IF EXISTS "Gestion des pieces financieres par tenant" ON public.finance_documents;
CREATE POLICY "Gestion des pieces financieres par tenant" ON public.finance_documents
    FOR ALL USING (public.is_tenant_member(tenant_id));

DROP POLICY IF EXISTS "Gestion des transactions bancaires par tenant" ON public.bank_transactions;
CREATE POLICY "Gestion des transactions bancaires par tenant" ON public.bank_transactions
    FOR ALL USING (public.is_tenant_member(tenant_id));

-- SEED DES COMPTES GFA CAMPARDOU
INSERT INTO public.finance_accounts (tenant_id, name, account_type, owner_name, initial_balance)
SELECT t.id, v.name, v.account_type, v.owner_name, 0
FROM public.tenants t
CROSS JOIN (
    VALUES
        ('CIC - Compte Courant GFA', 'bank_checking', 'GFA Campardou'),
        ('Spiko - Compte Rémunéré GFA', 'bank_savings', 'GFA Campardou'),
        ('CCA - Jean-Frédéric', 'cca', 'Jean-Frédéric REAL'),
        ('CCA - Jean-Pierre', 'cca', 'Jean-Pierre REAL'),
        ('CCA - Jacques', 'cca', 'Jacques REAL'),
        ('CCA - Maurice', 'cca', 'Maurice REAL')
) AS v(name, account_type, owner_name)
WHERE t.slug = 'gfa-campardou'
ON CONFLICT (tenant_id, name) DO NOTHING;

-- DECLARATION DU WORKFLOW DANS LE RUNNER / COCKPIT (sans Windmill, schéma ARCH-SYS-2026-01)
DO $$
BEGIN
    IF to_regclass('public.workflows') IS NOT NULL THEN
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'workflows'
              AND column_name = 'script_path'
        ) THEN
            INSERT INTO public.workflows (slug, name, description, script_path, is_active)
            VALUES (
                'mycampardou-compta-ingest',
                'MyCampardou — Ingestion Factures Drive',
                'Outil 1 (Lot 1) : Scan Drive Factures, extraction IA hybride (Ollama / Gemini Flash), insertion GSheet & Supabase RLS.',
                'worker/tasks/mycampardou_compta_ingest.py',
                true
            )
            ON CONFLICT (slug) DO UPDATE
            SET
                name = EXCLUDED.name,
                description = EXCLUDED.description,
                script_path = EXCLUDED.script_path,
                is_active = true;
        ELSE
            INSERT INTO public.workflows (slug, name, description, is_active)
            VALUES (
                'mycampardou-compta-ingest',
                'MyCampardou — Ingestion Factures Drive',
                'Outil 1 (Lot 1) : Scan Drive Factures, extraction IA hybride (Ollama / Gemini Flash), insertion GSheet & Supabase RLS.',
                true
            )
            ON CONFLICT (slug) DO UPDATE
            SET
                name = EXCLUDED.name,
                description = EXCLUDED.description,
                is_active = true;
        END IF;
    END IF;
END $$;
