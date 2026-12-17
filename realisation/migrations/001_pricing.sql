create table connections (
  account text primary key, tenant text not null,
  version integer not null default 0, enabled boolean not null default true,
  next_ms bigint not null default 0, last_claim bigint not null default 0
);
create table recipes (
  account text references connections, version integer, config jsonb not null,
  primary key(account, version)
);
create table suppressed (
  account text references connections, person text, primary key(account, person)
);
create table runs (
  id uuid primary key default gen_random_uuid(),
  account text not null, person text not null, origin text not null, version integer not null,
  state text not null check (state in ('public','prompt','waiting','link','complete','expired','stopped','failed','killed')),
  deadline bigint not null, evidence_until bigint, closed bigint, prompt_at bigint, message text, recipient text,
  foreign key(account, version) references recipes,
  unique(account,origin), unique(account,id),
  check (recipient is null or recipient=person),
  check ((closed is null) = (state in ('public','prompt','waiting','link')))
);
create unique index one_open on runs(account,person) where closed is null;
create index expiry on runs((coalesce(evidence_until,deadline))) where closed is null;

create table effects (
  id uuid primary key default gen_random_uuid(), run uuid not null, account text not null,
  step text not null check (step in ('public','prompt','link')),
  state text not null default 'ready' check (state in ('ready','claimed','sending','unknown','accepted','failed','cancelled')),
  due bigint not null, lease bigint, fence integer not null default 0,
  tries integer not null default 0 check(tries between 0 and 3),
  foreign key(account,run) references runs(account,id),
  unique(run,step)
);
create index ready on effects(due,account) where state='ready';
create index leases on effects(lease) where state in ('claimed','sending');
create table attempts (
  id uuid primary key default gen_random_uuid(), effect uuid not null references effects,
  fence integer not null, started bigint not null,
  outcome text not null default 'sending' check(outcome in ('sending','unknown','accepted','retry','permanent')),
  permit_hash text not null, handed_at bigint, evidence jsonb, unique(effect,fence)
);
create table inbox (
  account text references connections, kind text, source text, person text not null,
  occurred bigint not null, admitted bigint not null, decision text not null, classification text not null,
  attempt uuid references attempts, reply_to text,
  primary key(account,kind,source)
);
create index parked on inbox(attempt,admitted) where decision='parked';

create sequence claim_order;

create index recent_runs on runs(account,person,closed) where closed is not null;
