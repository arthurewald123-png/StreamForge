-- Cole isto no Supabase: SQL Editor > New query > Run
create table if not exists public.analises (
  id text primary key,
  criado_em double precision not null,
  titulo text,
  link text,
  dados jsonb not null
);
create index if not exists analises_criado_em_idx on public.analises (criado_em desc);
-- Segurança: ninguém de fora acessa a tabela direto. Só o servidor, com a chave secreta.
alter table public.analises enable row level security;
