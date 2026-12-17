alter table connections
  add column if not exists confirmed boolean not null default false,
  add column if not exists retired_before bigint not null default 0;

create or replace function replay_digest(person text, occurred bigint, classification text, reply_to text)
returns bytea language sql immutable as $$
  select sha256(convert_to(jsonb_build_array($1,$2,$3,$4)::text,'UTF8'))
$$;

create table if not exists replay_keys (
  account text not null references connections(account),
  kind text not null,
  source text not null,
  person text check ((kind='dm')=(person is not null)),
  digest bytea not null,
  decision text not null,
  retain_until bigint not null,
  check_at bigint not null,
  primary key(account,kind,source)
);

create index if not exists replay_due
  on replay_keys(account,check_at);

do $$
begin
  insert into replay_keys(account,kind,source,person,digest,decision,retain_until,check_at)
  select account,kind,source,case when kind='dm' then person end,
    replay_digest(person,occurred,classification,reply_to),
    decision,
    greatest(admitted, occurred) + 604800000,
    greatest(admitted, occurred) + 21600000
  from inbox
  on conflict (account,kind,source) do nothing;

  if exists (
    select 1
    from inbox i
    join replay_keys k using (account,kind,source)
    where k.digest is distinct from replay_digest(i.person,i.occurred,i.classification,i.reply_to)
       or k.person is distinct from case when i.kind='dm' then i.person end
  ) then
    raise exception 'replay key digest or person mismatch';
  end if;
end
$$;

alter table inbox drop constraint if exists inbox_replay_keys_fkey;
alter table inbox add constraint inbox_replay_keys_fkey
  foreign key (account,kind,source) references replay_keys(account,kind,source)
  deferrable initially deferred;
