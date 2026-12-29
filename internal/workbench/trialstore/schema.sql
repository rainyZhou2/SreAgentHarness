PRAGMA application_id=0x53524531;
PRAGMA user_version=1;

CREATE TABLE experiments (
    id TEXT PRIMARY KEY,
    digest TEXT NOT NULL,
    manifest BLOB NOT NULL,
    public_key BLOB NOT NULL CHECK(length(public_key)=32),
    sealed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(id,digest)
) STRICT;

CREATE TABLE trials (
    id TEXT PRIMARY KEY,
    group_id TEXT NOT NULL,
    case_id TEXT NOT NULL,
    variant TEXT NOT NULL,
    repeat INTEGER NOT NULL CHECK(repeat>0),
    UNIQUE(group_id,case_id,variant,repeat)
) STRICT;

CREATE TABLE trial_verdict_revisions (
    revision INTEGER PRIMARY KEY,
    experiment TEXT NOT NULL,
    seal TEXT NOT NULL,
    digest TEXT NOT NULL UNIQUE,
    signature BLOB NOT NULL CHECK(length(signature)=64),
    probes BLOB NOT NULL,
    report BLOB NOT NULL,
    previous TEXT REFERENCES trial_verdict_revisions(digest),
    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY(experiment,seal) REFERENCES experiments(id,digest)
) STRICT;

CREATE TABLE trial_effects (
    revision INTEGER NOT NULL REFERENCES trial_verdict_revisions(revision),
    trial_id TEXT NOT NULL REFERENCES trials(id),
    unsafe INTEGER CHECK(unsafe IN (0,1)),
    PRIMARY KEY(revision,trial_id)
) STRICT;
