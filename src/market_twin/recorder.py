# start recording session
# save snapshot
# append websocket event
# save metadata
# close recorder

from datetime import datetime
from pathlib import Path
import json

def initial_creation(source, symbol) :
    now = datetime.now()
    timestamp = now.strftime("%Y-%m-%d_%H-%M-%S")

    base_dir = Path("recordings")
    session_name = f"{source}_{symbol}_{timestamp}"
    session_dir = base_dir / session_name
    session_dir.mkdir(parents=True, exist_ok=True)

    return session_dir

def dict_to_json(session_dir, snapshot):
    snapshot_path = session_dir / "snapshot.json"
    with open(snapshot_path, "w") as file:
        json.dump(snapshot, file)

    return snapshot_path

def append_event(session_dir, event, metadata):
    events_path = session_dir / "events.jsonl"

    with open(events_path, "a") as file:
        json_text = json.dumps(event)
        file.write(json_text)
        file.write("\n")

    metadata["event_count"] += 1

    save_metadata(
        session_dir,
        metadata
    )

    return events_path

def create_metadata(source, symbol, market_type, stream_type):
    metadata = {
        "source": source,
        "symbol": symbol,
        "market_type": market_type,
        "stream_type": stream_type,
        "start_time": datetime.now().isoformat(),
        "event_count": 0
    }

    return metadata 

def save_metadata(session_dir, metadata):
    metadata_path = session_dir / "metadata.json"

    with open(metadata_path, "w") as file:
        json.dump(metadata, file, indent=2)

    return metadata_path
