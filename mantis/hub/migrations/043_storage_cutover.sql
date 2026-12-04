CREATE TABLE storage_cutover (
  id INTEGER PRIMARY KEY CHECK (id=1),
  epoch INTEGER NOT NULL CHECK (epoch>0),
  phase TEXT NOT NULL CHECK (phase IN ('writable','frozen')),
  cutover_id TEXT NOT NULL,
  changed_at INTEGER NOT NULL CHECK (changed_at>=0),
  CHECK (phase<>'frozen' OR cutover_id<>'')
);

INSERT INTO storage_cutover(id,epoch,phase,cutover_id,changed_at) VALUES(1,1,'writable','',0);
