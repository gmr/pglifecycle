# Known Limitations

This page lists the limits that we know of in pglifecycle 2.0.

The main workflow is solid: `pull` a database, `build` the project,
and `deploy` the project to a database. A project that `pull` writes
gives an empty deploy plan for the database that it came from, and
the gates test this on each change.

Most limits are in two areas:

- A form that you write by hand, which PostgreSQL keeps in another
  form. `deploy` then finds a change on each run. Write the form that
  `pull` writes.
- Rare shapes of objects, or an object type that `pull` does not
  model.

Some limits are already described with the command that they apply
to. This page links to those descriptions and does not repeat them.

## Pull

`pull` writes each dump entry that it cannot model to
`remaining.yaml`, and then fails. Use `--allow-unsupported` to accept
the project without these entries. See
[Unsupported dump entries](commands.md#unsupported-dump-entries).

- **Security labels on the attributes of a composite type.** The
  project does not manage them. PostgreSQL does not support security
  labels on the attributes of a composite type
  (`SecLabelSupportsObjectType` in `seclabel.c` refuses
  `OBJECT_ATTRIBUTE`).

- **A project that was pulled before `pull` wrote the tablespace of an
  index.** Such a project has no `tablespace:` on an index that is in
  a tablespace other than the default. `deploy` now finds that index
  different from the database, and plans `DROP INDEX` and `CREATE
  INDEX` with no `TABLESPACE`, which moves the index to the default
  tablespace. The header of the plan still says `destructive
  statements: none`. Run `pull --update` before you deploy.

## Build

- **Settings and the database comment.** The archive restores the
  settings and the comment of the database only with `pg_restore
  --create`. See [build](commands.md#build).

## Deploy: false changes for hand-written forms

`deploy` compares some fields as text. PostgreSQL keeps these fields
in its own form, and `pull` writes that form. A field in another form
is a change on each deploy, so the plan is never empty. The change
does no harm, but it hides real changes.

The workaround is the same for each item: write the form that `pull`
writes. To find that form, apply the change one time, then `pull` the
database and copy the field from the file.

These limits are already described:

- Expressions (defaults, CHECK constraints, index and policy
  expressions, generated columns): the casts and parentheses that
  PostgreSQL adds. See
  [Destructive statements and limits](commands.md#destructive-statements-and-limits).
- `sql_body` of a function or procedure, generated columns, the
  default operator class of an index, and a tablespace that is the
  default. See [Conventions](project-format.md#conventions).
- Row filters of publications and expressions of statistics. See
  [Destructive statements and limits](commands.md#destructive-statements-and-limits).
- A project that you pull with another `--style`. See [pull](commands.md#pull).

These limits are new on this page:

- **View and materialized view queries with `--dump`.** `deploy`
  formats the `query` of a view or a materialized view as `pull` does,
  so its layout and a `;` at the end are not a change. PostgreSQL also
  adds casts and parentheses to the query (`name = 'x'` becomes
  `(name = 'x'::text)`). Against a live database, the server deparses
  the project query, so these are not a change (see
  [deploy](commands.md#deploy)). With `--dump` there is no server, and
  when the server cannot deparse a query (for example, the query uses
  a table that is new in the project), deploy compares the formatted
  text. Then a query without the casts is a change on each deploy:
  `CREATE OR REPLACE VIEW` for a view, and a drop and create for a
  materialized view. Write them as `pull` writes them.
- **Column defaults and partition bounds with `--dump`.** PostgreSQL
  keeps a default `'x'` on a text column as `'x'::text`, and a RANGE
  bound `'2020-01-01'` on a timestamp key as `'2020-01-01 00:00:00'`.
  Against a live database, the server gives the stored form, so these
  are not a change. With `--dump`, deploy compares the text. Deploy
  also compares the text when it does not send the value to the
  server (a bound that is not a literal, for example), when the server
  cannot make the temporary table, for the default of a domain, and
  for the default that a child table gives an inherited column that
  it does not declare (`column_defaults`). Write them as `pull` writes
  them.
- **A relative time word in a default or a partition bound.** A
  string literal with the word `now`, `today`, `tomorrow` or
  `yesterday` that PostgreSQL reads as a date or time (for example
  `'today 12:00:00'::timestamptz`) is not a form that `pull` can write
  back. PostgreSQL reads the word once, when the `CREATE` or `ALTER`
  runs, and keeps the value that it computed
  (`'2026-12-15 12:00:00+00'::timestamp with time zone`). The project
  still has the word, so `deploy` plans the change again on each run
  (`SET DEFAULT` for a default), also after `--apply`. Here the change
  is not harmless: when the plan is applied on a later day, PostgreSQL
  reads the word again, and the later inserts get another default.
  For this reason deploy does not send such a value to the server to
  find the stored form (for a default, when the column or a cast has a
  date or time type), and it compares the text. This is the same with
  a live database and with `--dump`. A text default is not affected:
  `DEFAULT 'now'` on a text column stays text, and it is not a change.
  Write a fixed literal in the stored form
  (`'2026-01-01 12:00:00+00'::timestamp with time zone`) in the
  project. A default that calls a function, such as `now()` or
  `CURRENT_TIMESTAMP`, is not affected: PostgreSQL keeps the call, and
  the plan is empty. For a value that must change with time, do not
  keep it in the project: set it in a trigger, or in a job that runs
  on the database.

## Deploy: order and rebuild limits

When `deploy` cannot make a change safely, it withholds the change
(without `--allow-drop`) or stops with an error. In some cases below,
it writes a script that fails on apply. The script runs in one
transaction, so the database does not change.

These limits are already described:

- Dependent objects that `deploy` cannot make again, objects that
  `--exclude-table` or `--exclude-schema` hides, and the rebuild of a
  table with attached partitions, inheritance children or owned
  sequences. See
  [Destructive statements and limits](commands.md#destructive-statements-and-limits).
- Changes that fall back to drop and create, for example a column
  type, the column order, partitioning and storage parameters. See
  [Change reconciliation](commands.md#change-reconciliation).
- A subscription refresh and changes to `slot_name`, `two_phase`,
  `failover` and `retain_dead_tuples`. See
  [Destructive statements and limits](commands.md#destructive-statements-and-limits).
- Roles, users and tablespaces: `deploy` does not change them. See
  [Destructive statements and limits](commands.md#destructive-statements-and-limits).

These limits are new on this page:

- **A change to a primary key or a unique constraint that other
  objects use.** `deploy` drops the constraint and adds it again in
  place. It drops a foreign key that references the constraint first,
  and adds it again after the constraint. When the project also
  changes or removes that foreign key, or `deploy` rebuilds its table,
  or an object of another type (a view, for example) depends on the
  constraint, `deploy` stops with an error (with `--allow-drop`).
  Make such a change by hand, then `pull` the database.
- **A new column with a default that calls a new function.** When the
  function has a SQL-standard body (`sql_body`), it can read the new
  column, so `deploy` adds the column with no default, then makes the
  function, then sets the default. Thus the rows that the table has
  get NULL in the new column, not the default. With `nullable: false`,
  the ADD COLUMN fails on a table that has rows. To give the rows a
  value, add the column by hand and fill it, then deploy.
- **A rebuild that calls a new function that reads the object.** The
  drop and create of an object wait for a new function that they
  call. When that function has a SQL-standard body that reads the
  object, the function and the object need each other first, and the
  script fails on apply. Deploy the function first, then the rest.
- **A change from integer to serial.** For a column that does not own
  a sequence in the database, `deploy` makes a new sequence that
  starts at 1, sets the default and links the sequence to the column.
  It does not move the sequence past the values that the column has.
  Before you add rows, set the sequence with `setval()`.
- **NO INHERIT on one of two parents.** When a child has a NOT NULL
  from two parents, and only one parent changes it to `NO INHERIT`,
  the child keeps a NOT NULL of its own. PostgreSQL cannot remove it
  while the other parent gives the NOT NULL. Give the child that NOT
  NULL in the project, as `pull` writes it.
- **The privileges of a function of an extension.** pg_dump writes
  these privileges as changes to the initial privileges of the
  extension (`pg_init_privs`). Against a live database, `deploy` reads
  `pg_init_privs`. With `--dump` there is no server, so `deploy`
  applies the changes to the built-in privileges, which give EXECUTE
  to PUBLIC. Thus, when the extension revokes EXECUTE from PUBLIC and
  the database grants it again later, `deploy --dump` does not revoke
  it. Also, in a schema with two or more extensions, `build` cannot
  find the extension of a function. It writes the privileges of the
  function without a dependency on a project object, and it logs this
  only at debug level. `deploy` then does not compare these
  privileges. Change these privileges by hand.

## Connection and CLI

These limits are already described:

- A role that is not a superuser cannot read subscriptions and the
  options of most user mappings. See [deploy](commands.md#deploy).
- pglifecycle does not read `pg_service.conf` to show the connection.
  See [pull](commands.md#pull).
