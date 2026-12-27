"""Copy only verified file drops into the durable replay layer."""
from .core import canonical
from .storage import committed, publish, store


def ingest_files(day, source):
    landing, raw = store("landing"), store("raw")
    batches = []
    for key in landing.list(f"{source}/date={day}/"):
        if not key.endswith("/_SUCCESS"):
            continue
        prefix = key.rsplit("/", 1)[0]
        manifest = committed(landing, prefix)
        if not committed(raw, prefix):
            for obj in manifest["objects"]:
                raw.put(obj["key"], landing.get(obj["key"]))
            if raw.exists(prefix + "/manifest.json"):
                raw.delete(prefix + "/manifest.json")
            metadata = {k: v for k, v in manifest.items() if k != "objects"}
            publish(raw, prefix, manifest["objects"], metadata)
        batches.append(prefix)
        import os
        if not os.getenv("LOCAL_ROOT"):
            from .warehouse import Warehouse
            warehouse = Warehouse()
            warehouse.execute(f"MERGE `{warehouse.project}.ops.source_readiness` t USING(SELECT @source source,@day source_date,@revision revision) s ON t.source=s.source AND t.source_date=s.source_date AND t.revision=s.revision WHEN NOT MATCHED THEN INSERT(source,source_date,revision,ingested_at) VALUES(s.source,s.source_date,s.revision,CURRENT_TIMESTAMP())",
                              {"source": ("STRING", source), "day": ("DATE", day), "revision": ("STRING", manifest.get("revision", "original"))})
    if not batches:
        raise FileNotFoundError(f"source={source} date={day}: no verified drops")
    return batches
